"""Derive.xyz linear swap behavior.

Derive v3 splits every private read across three surfaces: regular open
orders (``get_open_orders``), resting trigger orders (``get_trigger_orders``),
and terminal orders (``get_order_history``). ``get_order`` answers only for
open regular orders and 404s on everything else, including untriggered
triggers, so every order lookup scans the listings instead of the single
order endpoint. A fired trigger settles in place — the fill's ``order_id``
is the trigger's own id, there is no parent/child pair.

Margin is held in per risk universe subaccounts. Every private call takes an
explicit ``subaccount_id`` param; the behavior resolves the subaccount that
covers an instrument's risk universe for order operations and fans account
wide reads (positions, orders, history, trades) out over every discovered
subaccount. ``options['subaccount_id']`` remains the single subaccount
override, and the private watch channels — which are subaccount scoped —
follow it.

Position protection is two owned reduce only trigger legs per position
(``stoploss``/``takeprofit`` at mark) placed as limit orders whose limit
price equals the trigger price — Derive has no market on trigger order type.
Legs carry deterministic ``ute<hash>`` labels so reads and clears survive a
restart without local state.

Verified on the testnet; see ``not_push/ccxt/DERIVE_FINDINGS.md``.
"""

from __future__ import annotations

import importlib
import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from unified_trading_execution.adapter import (
    Adapter,
    PositionProtectionCapability,
)
from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import (
    CcxtOrderRequest,
    entry_client_order_id,
    is_same_client_order_id,
    to_derive_client_order_id,
)
from unified_trading_execution.ccxt.positions import (
    apply_derive_position_identity,
    parse_position,
)
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    derive_is_protection_id,
    derive_protection_client_order_ids,
    derive_trigger_price_type,
    is_derive_protection_entry,
    parse_derive_protection_entry,
)
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    order_id_client_map,
    to_platform_order_snapshot,
    translate_open_order,
)
from unified_trading_execution.ccxt.streams import order_from_stream
from unified_trading_execution.ccxt.venues.base import (
    OrderHint,
    VenueBehavior,
    signed_position_quantity,
)
from unified_trading_execution.errors import (
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
)
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderSide,
    OrderStatus,
    OrderType,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    FillRecord,
    OrderRecord,
    OrderRecoveryContext,
    OrderResolution,
    OrderResolutionKind,
    OrderResult,
    PlatformOrderSnapshot,
    TpSlAttachment,
    UnifiedOrder,
)
from unified_trading_execution.types.position import Position

if TYPE_CHECKING:
    from unified_trading_execution.ccxt.adapter import CcxtAdapter

logger = logging.getLogger(__name__)

_CLOSED_LOOKUP_MARGIN_MS = 3_600_000
# ccxt's default ``signature_expiry_sec`` is ``now + 7776000``, exactly the
# venue's 90 day upper bound; the venue rejects it when its clock lags, so
# every order signs a pinned ~46 day expiry instead.
_SIGNATURE_EXPIRY_OFFSET_SEC = 4_000_000
# ``max_fee`` is a required USDC ceiling on every create. 100 USDC covers the
# fee on any order size this profile trades; ``options['max_fee']`` overrides.
_DEFAULT_MAX_FEE = "100"
# A market order signs ``limit_price`` as its worst acceptable price. The
# venue does not band check market bounds, and a +5%/-5% bound filled live on
# testnet, so the bound is the mark reference widened by this margin.
_MARKET_BOUND_MARGIN = Decimal("0.05")
# ``get_order_history`` lags terminal transitions by tens of seconds, so a
# cancel or fill read back immediately after the fact misses every listing.
# Terminal results parsed this session are served from a short lived cache
# until the history listing catches up.
_TERMINAL_CACHE_TTL_SEC = 900.0


@dataclass(frozen=True, slots=True)
class _PendingOrder:
    """Per submission facts ``prepare_order`` resolves for ``build_order_request``."""

    subaccount_id: int
    market_price_bound: str | None


@dataclass(frozen=True, slots=True)
class _Subaccount:
    """One margin subaccount and the risk universe it covers."""

    subaccount_id: int
    risk_universe_id: int | None
    collateral: Decimal


def _ethereum_address(private_key: str) -> str:
    """Recover the ``0x`` address a private key signs as.

    ``eth_account`` ships with ccxt's dependency set but stays an optional
    import so a public only install never pays for it; a configured
    ``options['derive_signer_address']`` bypasses this entirely.
    """
    try:
        module: Any = importlib.import_module("eth_account")
    except ImportError as exc:
        raise PlatformError(
            "Derive credentials need the key's signer address: install "
            "eth_account or set options['derive_signer_address']"
        ) from exc
    return str(module.Account.from_key(private_key).address)


class DeriveLinearSwapBehavior(VenueBehavior):
    """Derive.xyz USDC margined perpetual swaps on the v3 API."""

    def __init__(self, adapter: CcxtAdapter) -> None:
        super().__init__(adapter)
        self._pending_orders: dict[str, _PendingOrder] = {}
        self._subaccounts: list[_Subaccount] | None = None
        self._risk_universes: dict[str, int] | None = None
        self._terminal_cache: dict[str, tuple[float, OrderResult]] = {}

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        return to_derive_client_order_id(client_order_id)

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def declared_order_types(self) -> frozenset[OrderType]:
        # Derive trigger orders are always limit orders carrying a trigger
        # price; there is no market on trigger type, so unified STOP is not
        # declared.
        return frozenset({OrderType.MARKET, OrderType.LIMIT, OrderType.STOP_LIMIT})

    def apply_environment(self, client: Any) -> None:
        """Select the Derive testnet through sandbox mode.

        ``set_sandbox_mode`` routes REST to ``testnet.api.derive.xyz/v3`` and
        WS to the testnet socket for both the DEMO and SANDBOX profile
        environments; there is no separate demo trading flag.
        """
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment not in (CcxtEnvironment.DEMO, CcxtEnvironment.SANDBOX):
            raise PlatformConnectionError(
                f"Derive provides only a testnet environment, not {environment.value}"
            )
        client.set_sandbox_mode(True)

    def client_parameters(self, parameters: dict[str, Any]) -> None:
        """Map the adapter's key pair onto Derive's Ethereum credentials.

        ``api_key`` carries the ``0x``-prefixed private key and ``api_secret``
        the owner wallet address; ``walletAddress`` is the signer and
        defaults to the key's own address unless
        ``options['derive_signer_address']`` pins a session key. Public only
        configs pass through untouched.
        """
        private_key = parameters.pop("apiKey", None)
        owner = parameters.pop("secret", None)
        if not private_key or not owner:
            return
        options = parameters.setdefault("options", {})
        if not isinstance(options, dict):
            options = {}
            parameters["options"] = options
        signer = str(options.get("derive_signer_address") or "")
        if not signer:
            signer = _ethereum_address(str(private_key))
        parameters["privateKey"] = private_key
        parameters["walletAddress"] = signer
        options["deriveWalletAddress"] = str(owner)

    async def prepare_streams(self, client: Any) -> None:
        """Pin the subaccount the private watch channels subscribe to.

        Derive private channels are ``<subaccount_id>.orders``/``.trades``/
        ``.balances``/``.positions`` — one subaccount each, and the adapter's
        watch calls carry no params, so ``options['subaccount_id']`` is the
        only routing input. A configured value wins; otherwise the funded
        subaccount is discovered once. Streams then cover that one
        subaccount; REST reads still fan out over all of them.
        """
        options = getattr(client, "options", None)
        if not isinstance(options, dict) or options.get("subaccount_id") is not None:
            return
        subaccounts = await self._subaccount_rows(client)
        if not subaccounts:
            logger.warning("Derive stream subaccount could not be resolved; channels will fail")
            return
        primary = max(subaccounts, key=lambda row: row.collateral)
        options["subaccount_id"] = primary.subaccount_id

    async def prepare_order(self, order: UnifiedOrder) -> None:
        """Resolve the order's subaccount and market bound before the build.

        Derive margin is per risk universe, so the subaccount covering the
        instrument is resolved here where awaits are allowed; the request
        builder is synchronous and reads the result back. Market orders also
        need a live worst price bound because ccxt signs ``limit_price``
        into every order.
        """
        adapter = self._adapter
        client = adapter._require_client()
        client_order_id = order.client_order_id
        if client_order_id is None:
            raise PlatformError("Core must assign client_order_id before CCXT order placement")
        self._ensure_order_options(client)
        symbol = adapter._order_symbol(client, order.instrument)
        subaccount_id = await self._subaccount_for_symbol(client, symbol)
        bound = None
        if order.order_type is OrderType.MARKET:
            bound = await self._market_price_bound(client, order, symbol)
        self._pending_orders[client_order_id] = _PendingOrder(
            subaccount_id=subaccount_id, market_price_bound=bound
        )

    def build_order_request(
        self,
        order: UnifiedOrder,
        *,
        symbol: str,
        amount: str,
        price: str | None,
        stop_price: str | None,
    ) -> CcxtOrderRequest:
        """Build the venue request and attach the resolved subaccount."""
        pending = self._pending_orders.pop(order.client_order_id or "", None)
        if pending is None:
            raise PlatformError(
                "Derive order was not prepared; prepare_order must run before the request build"
            )
        request = super().build_order_request(
            order,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )
        if order.order_type is OrderType.MARKET:
            # ``_build_derive_request`` leaves the price empty; ccxt signs it
            # as the market order's worst price bound instead.
            request = replace(request, price=pending.market_price_bound)
        params = dict(request.params)
        params["subaccount_id"] = pending.subaccount_id
        params["signature_expiry_sec"] = int(time.time()) + _SIGNATURE_EXPIRY_OFFSET_SEC
        return replace(request, params=params)

    # ------------------------------------------------------------------
    # Translation
    # ------------------------------------------------------------------

    def parse_order_result(
        self,
        entry: Mapping[str, object],
        *,
        client_order_id: str,
        fallback_time: datetime,
    ) -> OrderResult:
        """Parse one order row and remember terminal states for read back.

        Derive's order history indexes terminal transitions with a lag, so
        the result just parsed is the freshest truth the session has; cache
        it until the listings catch up.
        """
        result = super().parse_order_result(
            entry, client_order_id=client_order_id, fallback_time=fallback_time
        )
        if result.status in (OrderStatus.FILLED, OrderStatus.CANCELLED):
            self._terminal_cache[client_order_id] = (time.monotonic(), result)
        return result

    def _cached_terminal(self, client_order_id: str) -> OrderResult | None:
        """Return a fresh terminal result parsed earlier this session, if any."""
        cached = self._terminal_cache.get(client_order_id)
        if cached is None:
            return None
        seen_at, result = cached
        if time.monotonic() - seen_at > _TERMINAL_CACHE_TTL_SEC:
            del self._terminal_cache[client_order_id]
            return None
        return result

    def translate_open_entry(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one REST open order, skipping owned protection legs."""
        if self._is_protection_leg(entry):
            return None
        return translate_open_order(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="derive",
        )

    def translate_stream_order(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one streamed order with the REST translator."""
        if self._is_protection_leg(entry):
            return None
        return order_from_stream(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="derive",
        )

    @staticmethod
    def _is_protection_leg(entry: Mapping[str, object]) -> bool:
        """Whether *entry* carries one of the adapter's owned leg ids."""
        return derive_is_protection_id(entry_client_order_id(entry, exchange_id="derive"))

    def translate_stream_position(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> Position:
        """Translate one streamed position leg.

        The positions channel pushes balance deltas only — no position id,
        no open time, no subscribe snapshot — so every row parses to
        ``position_id=None`` and the deduplicator drops it rather than
        guessing. REST ``fetch_positions`` stays authoritative. Verified
        against raw ``<sub>.positions`` payloads on testnet.
        """
        return parse_position(entry, instrument=instrument, fallback_time=fallback_time)

    def translate_stream_fill(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        client_order_id: str,
    ) -> FillRecord:
        """Translate one streamed trade; Derive pushes real ``trade_id``s."""
        return super().translate_stream_fill(
            entry, instrument=instrument, client_order_id=client_order_id
        )

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Return *position* with the Derive derived leg id when the venue omits one."""
        return apply_derive_position_identity(position, entry)

    def normalize_balance_entry(self, entry: Mapping[str, object]) -> Mapping[str, object]:
        """Rebuild the unified balance maps from the subaccount snapshot.

        Both the REST ``fetch_balance`` response and every ``<sub>.balances``
        push resolve to a structure whose per currency ``free``/``used`` are
        empty, so the split comes from the raw subaccount rows instead. The
        venue reports margin requirements as negative contributions, so the
        locked amount is their absolute value; it stays from the REST snapshot
        until the next one, which is the venue's own model. The structure's
        per currency total is authoritative when present, so a pushed
        ``new_balance`` is reported rather than the snapshot echo.
        """
        info = entry.get("info")
        rows = info if isinstance(info, list) else [info]
        snapshots = [
            row
            for row in rows
            if isinstance(row, Mapping) and isinstance(row.get("collaterals"), list)
        ]
        # A single snapshot (REST scoped to one subaccount, or the watched
        # subaccount a stream row belongs to) carries that subaccount's
        # authoritative totals in the parsed maps. A wallet wide REST read has
        # several rows, so each row's collateral amounts are summed instead.
        reported_total = _reported_totals(entry) if len(snapshots) == 1 else {}
        free: dict[str, object] = {}
        used: dict[str, object] = {}
        total: dict[str, object] = {}
        for row in snapshots:
            margin_used = abs(
                _decimal_or_none(row.get("positions_initial_margin"))
                + _decimal_or_none(row.get("open_orders_margin"))
            )
            collaterals = row.get("collaterals")
            if not isinstance(collaterals, list):
                continue
            for collateral in collaterals:
                if not isinstance(collateral, Mapping):
                    continue
                currency = collateral.get("currency") or collateral.get("asset_name")
                if not isinstance(currency, str) or not currency:
                    continue
                amount = reported_total.get(currency)
                if amount is None:
                    amount = _decimal_or_none(
                        collateral.get("amount") or collateral.get("mark_value")
                    )
                locked = margin_used if currency == "USDC" else Decimal("0")
                locked = min(locked, amount)
                key = currency
                free[key] = str(_decimal_or_none(free.get(key)) + amount - locked)
                used[key] = str(_decimal_or_none(used.get(key)) + locked)
                total[key] = str(_decimal_or_none(total.get(key)) + amount)
        if not total:
            return entry
        for currency, amount in reported_total.items():
            if currency in total:
                continue
            free[currency] = str(amount)
            used[currency] = str(Decimal("0"))
            total[currency] = str(amount)
        normalized = dict(entry)
        normalized["free"] = free
        normalized["used"] = used
        normalized["total"] = total
        return normalized

    def normalize_balance_response(self, response: Mapping[str, object]) -> Mapping[str, object]:
        """Normalize a REST ``fetch_balance`` response like a stream snapshot.

        CCXT's own parse leaves a non USDC collateral without ``free``/``used``
        and reports the USDC split from the same negative margin rows, so the
        response is rebuilt through the shared snapshot normalizer.
        """
        return self.normalize_balance_entry(response)

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        """Cancel one order by client id across the Derive order spaces.

        The venue cancel needs the instrument, the order id, and — for a
        resting trigger — the trigger namespace flag, so the entry is found
        first. The cancel response carries the terminal order row, which is
        parsed directly.
        """
        adapter = self._adapter
        venue_id = to_derive_client_order_id(client_order_id)
        found = await self._find_entry(client, client_order_id, venue_id)
        if found is None:
            raise OrderNotFoundError(client_order_id)
        entry, subaccount_id = found
        symbol = entry.get("symbol")
        order_id = entry.get("id")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("Derive order lookup returned no symbol")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("Derive order lookup returned no order id")
        params: dict[str, object] = {"subaccount_id": subaccount_id}
        if self.entry_is_trigger(entry):
            params["trigger"] = True

        async def cancel() -> Any:
            return await client.cancel_order(order_id, symbol, params)

        response = await adapter._call("cancel_order", cancel)
        if isinstance(response, Mapping) and response.get("id"):
            return self.parse_order_result(
                response,
                client_order_id=client_order_id,
                fallback_time=datetime.now(UTC),
            )
        # A thin cancel reply still moved the order to history; re-read it.
        found = await self._find_entry(client, client_order_id, venue_id)
        if found is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        entry, _ = found
        return self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        cached = self._cached_terminal(client_order_id)
        if cached is not None:
            return cached
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_derive_client_order_id(client_order_id)
        found = await self._find_entry(client, client_order_id, venue_id)
        if found is None:
            return None
        entry, _ = found
        return self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through the Derive order listings."""
        adapter = self._adapter
        client = adapter._require_client()
        cached = self._cached_terminal(context.client_order_id)
        if cached is not None:
            return OrderResolution(kind=OrderResolutionKind.FOUND, result=cached)
        venue_id = to_derive_client_order_id(context.client_order_id)
        hint = adapter._order_hints.get(context.client_order_id)
        if hint is None:
            hint = OrderHint(
                symbol=adapter._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        found = await self._find_entry(
            client,
            context.client_order_id,
            venue_id,
            since=context.submitted_at,
            hint=hint,
        )
        if found is not None:
            entry, _ = found
            return adapter._resolution_for(entry, context.client_order_id)
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="Derive open and history lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a snapshot only when the echoed client order id matches."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_derive_client_order_id(context.client_order_id)
        hint = adapter._order_hints.get(context.client_order_id)
        if hint is None:
            hint = OrderHint(
                symbol=adapter._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        found = await self._find_entry(
            client,
            context.client_order_id,
            venue_id,
            since=context.submitted_at,
            hint=hint,
        )
        if found is None:
            return None
        entry, _ = found
        echoed = entry_client_order_id(entry, exchange_id="derive")
        if echoed is not None and not is_same_client_order_id(
            echoed, venue_id, exchange_id="derive"
        ):
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id="derive"
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_position_entries(self, client: Any) -> object:
        """Return position rows for every subaccount, tagged with its id.

        ``get_positions`` is subaccount scoped, so each portfolio's rows are
        read separately and ``info.subaccount_id`` is injected — the venue
        omits it on the row — so the derived leg id stays unique when two
        subaccounts hold the same instrument.
        """
        entries: list[Mapping[str, object]] = []
        for subaccount_id in await self._subaccount_ids(client):

            async def fetch_positions(sid: int = subaccount_id) -> Any:
                return await client.fetch_positions(None, {"subaccount_id": sid})

            response = await self._adapter._call("fetch_positions", fetch_positions)
            if not isinstance(response, (list, tuple)):
                raise PlatformError("CCXT fetch_positions did not return a list")
            for entry in response:
                if not isinstance(entry, Mapping):
                    continue
                info = entry.get("info")
                merged_info = dict(info) if isinstance(info, Mapping) else {}
                merged_info["subaccount_id"] = subaccount_id
                merged = dict(entry)
                merged["info"] = merged_info
                entries.append(merged)
        return entries

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return every open order: regular and trigger spaces, all subaccounts."""
        entries: list[Mapping[str, object]] = []
        for subaccount_id in await self._subaccount_ids(client):
            entries.extend(await self._open_entries(client, subaccount_id, trigger=False))
            entries.extend(await self._open_entries(client, subaccount_id, trigger=True))
        return entries

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch fills from ``get_trade_history`` across every subaccount.

        Trade rows carry ``label`` (the client order id) and ``order_id`` in
        ``info``, so the venue ledger joins directly; the order id map covers
        rows whose label is empty. ``batch_status`` stays ``None`` over REST
        until settlement but the row is a valid fill at Proving already.
        """
        adapter = self._adapter
        client = adapter._require_client()
        if since is not None and since.tzinfo is None:
            raise ValueError("since must be timezone-aware (UTC)")
        since_ms = (
            None
            if since is None
            else max(0, int(since.timestamp() * 1000) - FILL_LOOKBACK_MARGIN_MS)
        )
        open_entries = await self.fetch_open_entries(client)
        trades = await self._trade_entries(client, since_ms=since_ms)
        if not trades:
            return {}

        id_map = {platform_id: cid for cid, platform_id in adapter._order_refs.items()}
        id_map.update(order_id_client_map(open_entries, exchange_id="derive"))
        unresolved = any(
            trade.get("clientOrderId") is None and trade.get("order") not in id_map
            for trade in trades
        )
        if unresolved:
            history_entries = await self._history_entries(client, since_ms=since_ms)
            id_map.update(order_id_client_map(history_entries, exchange_id="derive"))
        return adapter._translate_fills(client, trades, id_map)

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry is a resting trigger order, not a plain order."""
        info = entry.get("info")
        if isinstance(info, Mapping):
            raw_type = info.get("trigger_type")
            if isinstance(raw_type, str) and raw_type.strip():
                return True
        for key in ("triggerPrice", "stopLossPrice", "takeProfitPrice"):
            if entry.get(key) is not None:
                return True
        return False

    # ------------------------------------------------------------------
    # Position protection
    # ------------------------------------------------------------------

    def position_protection_capability(
        self, instrument: Instrument
    ) -> PositionProtectionCapability:
        if not self._supports_protection(instrument):
            return Adapter.position_protection_capability(self._adapter, instrument)
        return PositionProtectionCapability(
            supported=True,
            can_set_stop=True,
            can_set_take_profit=True,
            can_clear_stop=True,
            can_clear_take_profit=True,
            preserves_unmentioned_side=True,
            trigger_bases=frozenset({TrailingBasis.MARK}),
            min_reprice_interval_seconds=0.0,
            reprice_gap=False,
        )

    async def modify_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: TpSlAttachment | None = None,
        stop_loss: TpSlAttachment | None = None,
        trigger_basis: TrailingBasis | None = None,
    ) -> None:
        """Set or reprice protection on one Derive net position.

        Owned protective trigger orders are cancelled and confirmed gone
        before replacement. An unmentioned side keeps its price and trigger
        basis. Only the mark basis exists on this venue; any other requested
        basis is refused before the current legs are touched.
        """
        if not self._protection_profile(instrument):
            return await super().modify_position_tpsl(
                instrument,
                position_id,
                take_profit=take_profit,
                stop_loss=stop_loss,
                trigger_basis=trigger_basis,
            )
        if trigger_basis is not None:
            # Raises for every basis but mark, before any cancel runs.
            derive_trigger_price_type(trigger_basis)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            await self._clear_owned(client, symbol=symbol, position_id=position_id)
            raise OrderNotFoundError(position_id)
        assert entry is not None
        quantity = signed_position_quantity(entry)

        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        current = self.read_protection(owned, parse_derive_protection_entry)
        take_profit_price = self.merged_protection_price(
            client, symbol, take_profit, current.take_profit
        )
        stop_loss_price = self.merged_protection_price(client, symbol, stop_loss, current.stop_loss)
        take_profit_basis = trigger_basis if take_profit is not None else current.take_profit_basis
        stop_loss_basis = trigger_basis if stop_loss is not None else current.stop_loss_basis

        await self.validate_protection_prices(
            instrument,
            quantity,
            take_profit=take_profit if take_profit is not None else current.take_profit,
            stop_loss=stop_loss if stop_loss is not None else current.stop_loss,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )
        await self._cancel_protection_entries(client, owned)
        await self._await_cancelled(client, symbol=symbol, position_id=position_id)
        await self._place_legs(
            client,
            symbol,
            position_id=position_id,
            quantity=quantity,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )

    async def get_position_tpsl(
        self, instrument: Instrument, position_id: str
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read protection from the owned trigger legs for one position."""
        if not self._protection_profile(instrument):
            return await super().get_position_tpsl(instrument, position_id)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            return None
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        parsed = self.read_protection(owned, parse_derive_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on one Derive net position.

        Only the named sides are removed; the kept side is re-placed while
        the position stays open. A flat position cancels every owned order
        and re-places nothing.
        """
        if not self._protection_profile(instrument):
            return await super().clear_position_tpsl(
                instrument,
                position_id,
                take_profit=take_profit,
                stop_loss=stop_loss,
            )
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        if not owned:
            return
        current = self.read_protection(owned, parse_derive_protection_entry)
        clear_take_profit = take_profit and current.take_profit is not None
        clear_stop_loss = stop_loss and current.stop_loss is not None
        if not clear_take_profit and not clear_stop_loss:
            return
        remaining_take_profit = None if clear_take_profit else current.take_profit
        remaining_stop_loss = None if clear_stop_loss else current.stop_loss
        remaining_take_profit_basis = None if clear_take_profit else current.take_profit_basis
        remaining_stop_loss_basis = None if clear_stop_loss else current.stop_loss_basis

        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        flat = entry is None or signed_position_quantity(entry) == 0
        if not flat:
            assert entry is not None
            await self.validate_protection_prices(
                instrument,
                signed_position_quantity(entry),
                take_profit=remaining_take_profit,
                stop_loss=remaining_stop_loss,
                take_profit_basis=remaining_take_profit_basis,
                stop_loss_basis=remaining_stop_loss_basis,
            )

        await self._cancel_protection_entries(client, owned)
        await self._await_cancelled(client, symbol=symbol, position_id=position_id)
        if flat or (remaining_take_profit is None and remaining_stop_loss is None):
            return
        assert entry is not None
        await self._place_legs(
            client,
            symbol,
            position_id=position_id,
            quantity=signed_position_quantity(entry),
            take_profit_price=self.protection_price(client, symbol, remaining_take_profit),
            stop_loss_price=self.protection_price(client, symbol, remaining_stop_loss),
            take_profit_basis=remaining_take_profit_basis,
            stop_loss_basis=remaining_stop_loss_basis,
        )

    # ------------------------------------------------------------------
    # Subaccount and risk universe resolution
    # ------------------------------------------------------------------

    @staticmethod
    def _ensure_order_options(client: Any) -> None:
        """Default ``max_fee`` so creates always carry the required ceiling."""
        options = getattr(client, "options", None)
        if isinstance(options, dict):
            options.setdefault("max_fee", _DEFAULT_MAX_FEE)

    async def _subaccount_rows(self, client: Any) -> list[_Subaccount]:
        """Return the wallet's margin subaccounts, discovered once.

        A configured ``options['subaccount_id']`` short-circuits discovery:
        the deployment pins one subaccount and every read and write is
        scoped to it. Otherwise ``get_all_portfolios`` lists every
        subaccount with the risk universe it covers.

        The pin is read from the adapter config, not ``client.options``:
        ``prepare_streams`` writes the stream routing pin into
        ``client.options`` and that must not collapse REST fan-out or
        risk universe resolution to a single subaccount.
        """
        config_options = getattr(self._adapter._config, "options", None)
        configured = (
            config_options.get("subaccount_id") if isinstance(config_options, Mapping) else None
        )
        if configured is None:
            if self._subaccounts is None:
                self._subaccounts = await self._discover_subaccount_rows(client)
            return self._subaccounts
        pinned = int(configured)
        try:
            discovered = await self._discover_subaccount_rows(client)
        except Exception:
            discovered = []
        for row in discovered:
            if row.subaccount_id == pinned:
                return [row]
        return [_Subaccount(subaccount_id=pinned, risk_universe_id=None, collateral=Decimal("0"))]

    async def _discover_subaccount_rows(self, client: Any) -> list[_Subaccount]:
        """List every margin subaccount with its risk universe via portfolios."""
        options = getattr(client, "options", None)
        owner = ""
        if isinstance(options, dict):
            owner = str(options.get("deriveWalletAddress") or "")
        if not owner:
            owner = str(getattr(client, "walletAddress", "") or "")
        response = await self._adapter._call(
            "fetch_accounts",
            lambda: client.privatePostGetAllPortfolios({"wallet": owner}),
        )
        result = response.get("result") if isinstance(response, Mapping) else None
        rows = (
            result if isinstance(result, list) else ([result] if isinstance(result, dict) else [])
        )
        subaccounts: list[_Subaccount] = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            raw_id = row.get("subaccount_id")
            if raw_id is None:
                continue
            try:
                subaccount_id = int(raw_id)
            except (TypeError, ValueError):
                continue
            risk_universe = row.get("risk_universe_id")
            try:
                risk_universe_id = int(risk_universe) if risk_universe is not None else None
            except (TypeError, ValueError):
                risk_universe_id = None
            collateral = _decimal_or_none(
                row.get("collaterals_value") or row.get("subaccount_value")
            )
            subaccounts.append(
                _Subaccount(
                    subaccount_id=subaccount_id,
                    risk_universe_id=risk_universe_id,
                    collateral=collateral,
                )
            )
        self._subaccounts = subaccounts
        return subaccounts

    async def _subaccount_ids(self, client: Any) -> list[int]:
        """Return every subaccount id account wide reads must cover."""
        return [row.subaccount_id for row in await self._subaccount_rows(client)]

    async def _risk_universes_by_instrument(self, client: Any) -> dict[str, int]:
        """Map venue ``instrument_name`` to its risk universe id, once."""
        if self._risk_universes is not None:
            return self._risk_universes
        response = await self._adapter._call(
            "fetch_markets",
            lambda: client.publicPostGetAllInstruments(
                {"instrument_type": "perp", "expired": False}
            ),
        )
        result = response.get("result") if isinstance(response, Mapping) else None
        rows = (
            result.get("instruments")
            if isinstance(result, Mapping)
            else (result if isinstance(result, list) else [])
        )
        mapping: dict[str, int] = {}
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, Mapping):
                continue
            name = row.get("instrument_name")
            risk_universe = row.get("risk_universe_id")
            if name is None or risk_universe is None:
                continue
            try:
                mapping[str(name)] = int(risk_universe)
            except (TypeError, ValueError):
                continue
        self._risk_universes = mapping
        return mapping

    async def _subaccount_for_symbol(self, client: Any, symbol: str) -> int:
        """Return the subaccount covering *symbol*'s risk universe.

        Derive rejects an order whose subaccount does not own the
        instrument's risk universe, so the mapping is resolved per order.
        A single subaccount wallet — configured or discovered — needs no
        lookup.
        """
        subaccounts = await self._subaccount_rows(client)
        if not subaccounts:
            raise PlatformError("Derive account has no subaccounts; cannot place an order")
        if len(subaccounts) == 1 and subaccounts[0].risk_universe_id is None:
            # A pinned subaccount whose portfolios read failed carries no
            # risk universe; the venue enforces the match on the order.
            return subaccounts[0].subaccount_id
        markets = getattr(client, "markets", None)
        market = markets.get(symbol) if isinstance(markets, Mapping) else None
        instrument_name = market.get("id") if isinstance(market, Mapping) else None
        risk_universe: int | None = None
        if isinstance(instrument_name, str) and instrument_name.strip():
            risk_universe = (await self._risk_universes_by_instrument(client)).get(instrument_name)
        if risk_universe is not None:
            unknown: list[_Subaccount] = []
            for row in subaccounts:
                if row.risk_universe_id == risk_universe:
                    return row.subaccount_id
                if row.risk_universe_id is None:
                    unknown.append(row)
            if unknown:
                return unknown[0].subaccount_id
            raise PlatformError(
                f"Derive subaccount "
                f"{', '.join(str(row.subaccount_id) for row in subaccounts)} "
                f"does not cover risk universe {risk_universe} for {symbol!r}"
            )
        if len(subaccounts) == 1:
            return subaccounts[0].subaccount_id
        raise PlatformError(
            f"Derive has no subaccount covering risk universe {risk_universe!r} for {symbol!r}"
        )

    async def _market_price_bound(self, client: Any, order: UnifiedOrder, symbol: str) -> str:
        """Return the worst price bound a Derive market order must sign.

        ``limit_price`` is the worst acceptable execution price, not a
        resting limit; the bound is the mark reference widened by
        ``_MARKET_BOUND_MARGIN`` on the adverse side.
        """
        adapter = self._adapter
        ticker = await adapter.fetch_ticker(order.instrument)
        reference = None
        if ticker is not None:
            reference = ticker.mark if ticker.mark is not None else ticker.last
        if reference is None:
            raise PlatformError(
                f"Derive market order on {symbol} has no mark or last price for its bound"
            )
        bound = (
            reference * (Decimal("1") + _MARKET_BOUND_MARGIN)
            if order.side is OrderSide.BUY
            else reference * (Decimal("1") - _MARKET_BOUND_MARGIN)
        )
        return adapter._format_price(client, symbol, bound)

    # ------------------------------------------------------------------
    # Private lookups
    # ------------------------------------------------------------------

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        venue_id: str,
        *,
        hint: OrderHint | None = None,
        since: datetime | None = None,
    ) -> tuple[Mapping[str, object], int] | None:
        """Find one order by client id across subaccounts and order spaces.

        ``get_order`` only serves open regular orders, so the read chain is
        the open listings — regular then trigger — followed by the terminal
        history. Each row is matched on the echoed ``label``.
        """
        since_ms = self._history_since_ms(since)
        subaccounts = await self._subaccount_rows(client)
        for row in subaccounts:
            for trigger in (False, True):
                entries = await self._open_entries(client, row.subaccount_id, trigger=trigger)
                match = self._match_entry(entries, client_order_id, venue_id)
                if match is not None:
                    self._remember_hint(client_order_id, match)
                    return match, row.subaccount_id
        for row in subaccounts:
            entries = await self._history_entries_for(client, row.subaccount_id, since_ms=since_ms)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                self._remember_hint(client_order_id, match)
                return match, row.subaccount_id
        return None

    def _remember_hint(self, client_order_id: str, entry: Mapping[str, object]) -> None:
        symbol = entry.get("symbol")
        if isinstance(symbol, str) and symbol.strip():
            self._adapter._order_hints[client_order_id] = OrderHint(
                symbol=symbol, trigger=self.entry_is_trigger(entry)
            )

    def _match_entry(
        self,
        entries: list[Mapping[str, object]],
        client_order_id: str,
        venue_id: str,
    ) -> Mapping[str, object] | None:
        matches = [
            entry
            for entry in entries
            if is_same_client_order_id(
                entry_client_order_id(entry, exchange_id="derive"),
                venue_id,
                exchange_id="derive",
            )
        ]
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError("Derive listing returned multiple orders for one client order id")
        return matches[0]

    @staticmethod
    def _history_since_ms(reference: datetime | None) -> int | None:
        if reference is None:
            return None
        return max(0, int(reference.timestamp() * 1000) - _CLOSED_LOOKUP_MARGIN_MS)

    async def _open_entries(
        self,
        client: Any,
        subaccount_id: int,
        *,
        trigger: bool,
        symbol: str | None = None,
    ) -> list[Mapping[str, object]]:
        """Read one open order space for one subaccount."""
        params: dict[str, object] = {"subaccount_id": subaccount_id}
        if trigger:
            params["trigger"] = True

        async def fetch() -> Any:
            return await client.fetch_open_orders(symbol, None, None, params)

        response = await self._adapter._call("fetch_open_orders", fetch)
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT fetch_open_orders returned a non mapping entry")
            entries.append(entry)
        return entries

    async def _history_entries_for(
        self,
        client: Any,
        subaccount_id: int,
        *,
        since_ms: int | None,
    ) -> list[Mapping[str, object]]:
        """Read terminal orders (filled, cancelled, expired) for one subaccount."""
        params: dict[str, object] = {"paginate": True, "subaccount_id": subaccount_id}

        async def fetch() -> Any:
            return await client.fetch_canceled_and_closed_orders(None, since_ms, None, params)

        response = await self._adapter._call("fetch_canceled_and_closed_orders", fetch)
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_canceled_and_closed_orders did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError(
                    "CCXT fetch_canceled_and_closed_orders returned a non mapping entry"
                )
            entries.append(entry)
        return entries

    async def _history_entries(
        self, client: Any, *, since_ms: int | None
    ) -> list[Mapping[str, object]]:
        """Read terminal orders across every subaccount."""
        entries: list[Mapping[str, object]] = []
        for subaccount_id in await self._subaccount_ids(client):
            entries.extend(
                await self._history_entries_for(client, subaccount_id, since_ms=since_ms)
            )
        return entries

    async def _trade_entries(
        self, client: Any, *, since_ms: int | None
    ) -> list[Mapping[str, object]]:
        """Read the fill ledger across every subaccount."""
        entries: list[Mapping[str, object]] = []
        for subaccount_id in await self._subaccount_ids(client):
            params: dict[str, object] = {"paginate": True, "subaccount_id": subaccount_id}

            async def fetch(p: dict[str, object] = params) -> Any:
                return await client.fetch_my_trades(None, since_ms, None, p)

            response = await self._adapter._call("fetch_my_trades", fetch)
            if not isinstance(response, (list, tuple)):
                raise PlatformError("CCXT fetch_my_trades did not return a list")
            for entry in response:
                if not isinstance(entry, Mapping):
                    raise PlatformError("CCXT fetch_my_trades returned a non mapping entry")
                entries.append(entry)
        return entries

    # ------------------------------------------------------------------
    # Position protection internals
    # ------------------------------------------------------------------

    def _protection_profile(self, instrument: Instrument) -> bool:
        """Whether the configured profile can carry owned protective orders."""
        profile = self._adapter._config.profile_key
        return (
            profile.market_type is CcxtMarketType.SWAP
            and profile.subtype == "linear"
            and self._adapter._config.account_mode == "net"
            and instrument.asset_class is AssetClass.FUTURES
        )

    def _supports_protection(self, instrument: Instrument) -> bool:
        adapter = self._adapter
        return (
            self._protection_profile(instrument)
            and adapter._client is not None
            and adapter._connected
        )

    async def _position_entry(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> Mapping[str, object] | None:
        """Return the raw position entry for *position_id*, or ``None``."""
        adapter = self._adapter
        subaccount_id = await self._subaccount_for_symbol(client, symbol)

        def fetch_positions() -> Any:
            return client.fetch_positions(None, {"subaccount_id": subaccount_id})

        page = await adapter._call("fetch_positions", fetch_positions)
        if not isinstance(page, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        matches: list[Mapping[str, object]] = []
        for entry in page:
            if not isinstance(entry, Mapping):
                continue
            if entry.get("symbol") != symbol:
                continue
            # The derived id qualifies the symbol with the subaccount; the
            # bare symbol form is accepted for entries read without one.
            if position_id not in (f"{subaccount_id}:{symbol}", symbol):
                continue
            matches.append(entry)
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"Derive returned multiple positions for id {position_id!r} on {symbol}"
            )
        return matches[0]

    async def _protection_entries(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> list[Mapping[str, object]]:
        """Return the adapter's pending protective orders for one position."""
        subaccount_id = await self._subaccount_for_symbol(client, symbol)
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(
                symbol, None, None, {"trigger": True, "subaccount_id": subaccount_id}
            ),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        return [
            entry
            for entry in response
            if isinstance(entry, Mapping)
            and entry.get("symbol") == symbol
            and is_derive_protection_entry(entry, position_id=position_id)
        ]

    async def _cancel_protection_entries(
        self,
        client: Any,
        entries: list[Mapping[str, object]],
    ) -> None:
        """Cancel owned protective trigger orders through the trigger namespace."""
        adapter = self._adapter
        for entry in entries:
            order_id = entry.get("id")
            symbol = entry.get("symbol")
            if not isinstance(order_id, str) or not order_id.strip():
                raise PlatformError("Derive protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("Derive protective order has no symbol")
            subaccount_id = await self._subaccount_for_symbol(client, symbol)

            async def cancel_one(
                venue_id: str = order_id,
                market_symbol: str = symbol,
                sid: int = subaccount_id,
            ) -> Any:
                return await client.cancel_order(
                    venue_id, market_symbol, {"trigger": True, "subaccount_id": sid}
                )

            try:
                await adapter._call("cancel_order", cancel_one)
            except OrderNotFoundError:
                continue

    async def _await_cancelled(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> None:
        await self._adapter._await_owned_cancelled(
            lambda: self._protection_entries(client, symbol=symbol, position_id=position_id)
        )

    async def _clear_owned(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> None:
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        if not owned:
            return
        await self._cancel_protection_entries(client, owned)
        await self._await_cancelled(client, symbol=symbol, position_id=position_id)

    async def _place_legs(
        self,
        client: Any,
        symbol: str,
        *,
        position_id: str,
        quantity: Decimal,
        take_profit_price: str | None,
        stop_loss_price: str | None,
        take_profit_basis: TrailingBasis | None,
        stop_loss_basis: TrailingBasis | None,
    ) -> None:
        """Place the owned protective trigger orders for one position.

        Each leg is a reduce only limit order carrying a mark trigger at the
        same price — Derive has no market on trigger type, so the limit
        price is the trigger price itself. The venue derives ``stoploss``
        from ``stopLossPrice`` and ``takeprofit`` from ``takeProfitPrice``.
        """
        if take_profit_price is None and stop_loss_price is None:
            return
        if quantity == 0:
            raise PlatformError("a protective order needs a non zero position quantity")
        adapter = self._adapter
        self._ensure_order_options(client)
        subaccount_id = await self._subaccount_for_symbol(client, symbol)
        amount = adapter._format_amount(client, symbol, abs(quantity))
        side = "sell" if quantity > 0 else "buy"
        take_profit_id, stop_loss_id = derive_protection_client_order_ids(
            position_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_type=self._basis_text(take_profit_basis),
            stop_loss_type=self._basis_text(stop_loss_basis),
        )
        legs = (
            ("takeProfitPrice", take_profit_price, take_profit_id, take_profit_basis),
            ("stopLossPrice", stop_loss_price, stop_loss_id, stop_loss_basis),
        )
        for alias, leg_price, leg_id, _leg_basis in legs:
            if leg_price is None or leg_id is None:
                continue
            params: dict[str, object] = {
                "clientOrderId": leg_id,
                alias: leg_price,
                "trigger_price_type": "mark",
                "reduceOnly": True,
                "subaccount_id": subaccount_id,
                # Same pinned expiry as regular orders — ccxt's default sits
                # exactly on the venue's 90 day bound and flakes.
                "signature_expiry_sec": int(time.time()) + _SIGNATURE_EXPIRY_OFFSET_SEC,
            }

            async def place(
                p: dict[str, object] = params,
                px: str = leg_price,
            ) -> Any:
                return await client.create_order(symbol, "limit", side, amount, px, p)

            response = await adapter._call("place_order", place)
            if not isinstance(response, Mapping) or not response.get("id"):
                raise PlatformError("CCXT create_order response placed no protective order")

    @staticmethod
    def _basis_text(basis: TrailingBasis | None) -> str | None:
        """Return the trigger price type hashed into a protection id."""
        if basis is None:
            return None
        return derive_trigger_price_type(basis)


def _decimal_or_none(value: object) -> Decimal:
    if value is None or value == "":
        return Decimal("0")
    try:
        return as_decimal(value, field="collateral")
    except ValueError:
        return Decimal("0")


def _decimal_or_absent(value: object) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        return as_decimal(value, field="balance")
    except ValueError:
        return None


def _reported_totals(entry: Mapping[str, object]) -> dict[str, Decimal]:
    """Return the per currency totals the parsed structure already carries."""
    totals: dict[str, Decimal] = {}
    aggregate = entry.get("total")
    if isinstance(aggregate, Mapping):
        for currency, value in aggregate.items():
            amount = _decimal_or_absent(value)
            if isinstance(currency, str) and amount is not None:
                totals[currency] = amount
    for currency, account in entry.items():
        if currency in totals or not isinstance(account, Mapping):
            continue
        amount = _decimal_or_absent(account.get("total"))
        if amount is not None:
            totals[currency] = amount
    return totals
