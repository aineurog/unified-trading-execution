"""GRVT linear swap behavior.

GRVT splits orders into two id spaces on one account: book orders
(``0x0101...``) and trigger/algo orders (``0x0103...``). ``full/v1/order``
resolves neither trigger orders by client id nor reliably by algo id, so
every order lookup scans ``open_orders`` and ``order_history`` — the latter
is a unified listing that also carries still pending algo rows. ``create``
is asynchronous: it acks with ``order_id: "0x00"`` and the real id resolves
through those listings. Canceled algo rows in history carry the degenerate
``UNSPECIFIED`` state with empty per-leg arrays.

Trigger types are position relative: ``ascending`` on a buy and
``descending`` on a sell both select ``STOP_LOSS`` ("trigger on the adverse
side"), so a unified stop buy fires on a rise and a stop sell on a fall.
Trigger prices must be tick aligned.

Every ``create_order`` is EIP712 signed, so ``api_secret`` carries the
``0x`` private key; the venue's API key is accepted by the config but unused
on this path (ccxt's unified methods cannot reach ``sign_in_with_api_key``).
``options['accountId']`` pins the subaccount; a single subaccount wallet is
auto-discovered by ccxt's ``load_account_infos``.

Position protection is a sized reduce only market on trigger leg per side:
the venue rejects ``close_position`` orders from API clients (error 2117 —
first party clients only), so each leg carries the position quantity and
``reduceOnly``. Legs are recognized by the ``2**63`` high bit in their
deterministic client ids — order ids are masked below it — not by a venue
flag. ``trigger_by`` carries the price basis (``LAST``/``MARK``/``INDEX``).

Client order ids are numeric uint64 only on this venue — values above
``2**64 - 1`` collide into the maximum (verified on testnet), so a UUID
cannot be carried reversibly. Unified UUIDs are sent as the decimal form of
the first 63 bits of their SHA-256; this behavior keeps the reverse map for
the session so listings, streams, and fills still surface the UUID. After a
restart an order re-keys to its numeric venue id, which stays self
consistent; cid lookups always work because they encode the query.

Verified on testnet; see ``not_push/ccxt/GRVT_FINDINGS.md``.
"""

from __future__ import annotations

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
    entry_client_order_id,
    is_same_client_order_id,
    to_grvt_client_order_id,
)
from unified_trading_execution.ccxt.positions import (
    apply_grvt_position_identity,
    grvt_position_leg_id,
    parse_position,
)
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    grvt_is_protection_entry,
    grvt_protection_client_order_ids,
    grvt_trigger_price_type,
    parse_grvt_protection_entry,
)
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    order_id_client_map,
    to_platform_order_snapshot,
    trade_client_order_id,
    trade_order_id,
    translate_open_order,
)
from unified_trading_execution.ccxt.streams import order_from_stream
from unified_trading_execution.ccxt.venues.base import (
    OrderHint,
    VenueBehavior,
    require_market_trigger,
    signed_position_quantity,
)
from unified_trading_execution.errors import (
    InvalidOrderError,
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
)
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderStatus,
    OrderType,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    OrderRecord,
    OrderRecoveryContext,
    OrderResolution,
    OrderResolutionKind,
    OrderResult,
    PlatformOrderSnapshot,
    TpSlAttachment,
)
from unified_trading_execution.types.position import Position

if TYPE_CHECKING:
    from unified_trading_execution.ccxt.adapter import CcxtAdapter

logger = logging.getLogger(__name__)

_CLOSED_LOOKUP_MARGIN_MS = 3_600_000
# ``order_history`` indexes terminal transitions with a lag, so a cancel or
# fill read back immediately after the fact can miss the listing. Terminal
# results parsed this session are served from a short lived cache until the
# history listing catches up.
_TERMINAL_CACHE_TTL_SEC = 900.0
_HISTORY_LIMIT = 1000
_UNSPECIFIED_TRIGGER = "UNSPECIFIED"


@dataclass(frozen=True, slots=True)
class _ProtectionSide:
    """One side's resting protective orders and parsed attachment."""

    entries: list[Mapping[str, object]]
    attachment: TpSlAttachment | None
    basis: TrailingBasis | None


class GrvtLinearSwapBehavior(VenueBehavior):
    """GRVT USDT margined perpetual swaps on the v1 full trading API."""

    def __init__(self, adapter: CcxtAdapter) -> None:
        super().__init__(adapter)
        self._terminal_cache: dict[str, tuple[float, OrderResult]] = {}
        # Venue uint64 client id -> unified UUID, populated on every
        # submission and every resolved lookup so session reads can present
        # the id core issued. Entries are never evicted: a stale mapping is
        # harmless because venue ids are unique per account.
        self._cid_to_uuid: dict[str, str] = {}

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        venue_id = to_grvt_client_order_id(client_order_id)
        self._cid_to_uuid[venue_id] = client_order_id
        return venue_id

    def _unified_cid(self, venue_cid: str | None) -> str | None:
        """Return the UUID behind a venue client id when this session placed it."""
        if venue_cid is None:
            return None
        return self._cid_to_uuid.get(venue_cid, venue_cid)

    def _with_unified_cid(self, record: OrderRecord | None) -> OrderRecord | None:
        """Substitute the session UUID for a venue client id on one record."""
        if record is None or record.client_order_id is None:
            return record
        unified = self._cid_to_uuid.get(record.client_order_id)
        if unified is None or unified == record.client_order_id:
            return record
        return replace(record, client_order_id=unified, correlation_id=unified)

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def client_parameters(self, parameters: dict[str, Any]) -> None:
        """Map the adapter credentials onto GRVT's EIP712 private key.

        ``api_secret`` carries the ``0x`` private key every order signature
        needs. The venue API key is stashed on ``options`` instead of passed
        as ``apiKey``: ccxt refuses a config that carries both ``privateKey``
        and ``apiKey``, and ``apply_environment`` reinstalls it only for the
        duration of the api key login.
        """
        api_key = parameters.pop("apiKey", None)
        private_key = parameters.pop("secret", None)
        if private_key:
            parameters["privateKey"] = private_key
        # ccxt defaults ``builderFee`` on and signs every order with its own
        # builder address at ``builderRate``; the adapter never opts into a
        # third party fee, so the default is off unless configured.
        options = parameters.get("options")
        if isinstance(options, dict):
            options.setdefault("builderFee", False)
            if api_key:
                options["grvtApiKey"] = api_key

    def apply_environment(self, client: Any) -> None:
        """Select the GRVT testnet and reinstall api key sign in.

        ``set_sandbox_mode`` routes REST to ``*.testnet.grvt.io``; there is
        no separate demo flag, so DEMO and SANDBOX both land on testnet.

        ccxt's ``sign_in`` only knows the EIP712 wallet login
        (``auth/wallet/login``); GRVT dashboard accounts authenticate through
        ``auth/api_key/login`` instead. ``load_markets`` calls ``sign_in``
        whenever credentials exist, so the client method is replaced here —
        before ``load_markets`` runs — with the api key login followed by the
        same ``initialize_client``/``load_account_infos`` tail. The api key
        is set on the client only for the duration of the login call so
        ``uses_private_key`` never sees both credentials at order signing
        time.
        """
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment not in (CcxtEnvironment.DEMO, CcxtEnvironment.SANDBOX):
            raise PlatformConnectionError(
                f"GRVT provides only a testnet environment, not {environment.value}"
            )
        client.set_sandbox_mode(True)
        # ``set_sandbox_mode`` replaces ``urls['api']`` with the ``test``
        # dict, which carries only REST hosts — the pro client's ``ws``
        # entries are lost and would point at live hosts regardless.
        client_urls = getattr(client, "urls", None)
        api_urls = client_urls.get("api") if isinstance(client_urls, dict) else None
        if isinstance(api_urls, dict):
            api_urls["ws"] = {
                "publicMarket": "wss://market-data.testnet.grvt.io/ws/full",
                "privateTrading": "wss://trades.testnet.grvt.io/ws/full",
            }
        api_key = (
            client.options.pop("grvtApiKey", None)
            if isinstance(getattr(client, "options", None), dict)
            else None
        )
        if not api_key:
            return
        sign_in_with_api_key = client.sign_in_with_api_key
        initialize_client = client.initialize_client
        load_account_infos = client.load_account_infos

        async def _sign_in(params: dict[str, Any] | None = None) -> bool:
            params = params or {}
            client.apiKey = api_key
            try:
                await sign_in_with_api_key(params)
            finally:
                client.apiKey = None
            await initialize_client(params)
            await load_account_infos()
            return True

        client.sign_in = _sign_in

    def supports_balance_stream(self) -> bool:
        """GRVT publishes no balance channel; REST stays authoritative."""
        return False

    async def prepare_streams(self, client: Any) -> None:
        """Scope the position watch to instrument qualified selectors.

        GRVT ``v1.position`` only pushes for ``<sub_account_id>-<instrument>``
        selectors; the bare subaccount selector ccxt uses when ``watch_positions``
        gets no symbols delivers nothing (the order and fill channels accept the
        bare selector, position does not — verified against the live testnet
        feed). Every swap market is subscribed so no leg is missed.
        """
        watch_positions = getattr(client, "watch_positions", None)
        if not callable(watch_positions):
            return
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            return
        symbols = [
            symbol
            for symbol, market in markets.items()
            if isinstance(market, Mapping) and market.get("type") == "swap"
        ]
        if not symbols:
            return

        async def _watch_positions(
            requested: Any = None,
            since: Any = None,
            limit: Any = None,
            params: Any = None,
        ) -> Any:
            return await watch_positions(
                requested if requested is not None else symbols,
                since=since,
                limit=limit,
                params=params if params is not None else {},
            )

        client.watch_positions = _watch_positions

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
        """Parse one order row and remember terminal states for read back."""
        echoed = entry_client_order_id(entry, exchange_id="grvt")
        if isinstance(echoed, str) and echoed.strip():
            self._cid_to_uuid[echoed.strip()] = client_order_id
        result = super().parse_order_result(
            entry, client_order_id=client_order_id, fallback_time=fallback_time
        )
        if result.platform_order_id == "0x00":
            # GRVT acks asynchronously with ``order_id="0x00"`` — a sentinel,
            # not an assigned id; the real id only appears on read back.
            result = replace(result, platform_order_id=None)
        if result.status in (OrderStatus.FILLED, OrderStatus.CANCELLED):
            self._terminal_cache[client_order_id] = (time.monotonic(), result)
        return result

    def _cached_terminal(self, client_order_id: str) -> OrderResult | None:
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
        """Translate one REST open order, skipping protection legs."""
        if grvt_is_protection_entry(entry):
            return None
        record = translate_open_order(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="grvt",
        )
        return self._with_unified_cid(self._with_trigger_shape(record, entry))

    def translate_stream_order(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one streamed order with the REST translator."""
        if grvt_is_protection_entry(entry):
            return None
        record = order_from_stream(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="grvt",
        )
        return self._with_unified_cid(self._with_trigger_shape(record, entry))

    def translate_stream_position(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> Position:
        """Translate one streamed position leg with the synthesized leg id.

        GRVT ``v1.position`` rows carry no venue position id, so the shared
        stream translator would reject every update; the same
        ``<sub_account_id>:<symbol>`` identity the REST path synthesizes is
        applied here instead.
        """
        position = parse_position(entry, instrument=instrument, fallback_time=fallback_time)
        return apply_grvt_position_identity(position, entry)

    def resolve_fill_client_order_id(
        self,
        trade: Mapping[str, object],
        id_map: Mapping[str, str],
    ) -> str:
        """File a streamed fill under the session UUID when the venue echoes its u64 id.

        The ``v1.fill`` feed carries ``client_order_id`` as the numeric
        venue id; the order id join in the shared resolver misses market
        orders that fill before their stream update lands, so the session
        map is consulted first. Unknown venue ids fall through to the
        shared join.
        """
        info = trade.get("info")
        venue_cid = info.get("client_order_id") if isinstance(info, Mapping) else None
        if isinstance(venue_cid, str) and venue_cid.strip():
            unified = self._cid_to_uuid.get(venue_cid.strip())
            if unified is not None:
                return unified
        return super().resolve_fill_client_order_id(trade, id_map)

    @staticmethod
    def _with_trigger_shape(
        record: OrderRecord | None,
        entry: Mapping[str, object],
    ) -> OrderRecord | None:
        """Restore the trigger shape ccxt drops from the unified order.

        GRVT reports ``is_market`` and ``limit_price`` but never a unified
        ``triggerPrice``; a resting trigger must surface as STOP or
        STOP_LIMIT with the venue ``trigger_price`` as its stop price.
        """
        if record is None:
            return None
        info = entry.get("info")
        trigger = _trigger_metadata(info)
        if trigger is None:
            return record
        trigger_price = trigger.get("trigger_price")
        if trigger_price in (None, ""):
            raise PlatformError("GRVT trigger order is missing its trigger price")
        stop_price = as_decimal(trigger_price, field="trigger price")
        if record.order_type is OrderType.LIMIT:
            order_type = OrderType.STOP_LIMIT
        else:
            order_type = OrderType.STOP
        return replace(record, order_type=order_type, stop_price=stop_price)

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Return *position* with the GRVT derived leg id when the venue omits one."""
        return apply_grvt_position_identity(position, entry)

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry is a trigger/algo order, not a plain book order."""
        return _trigger_metadata(entry.get("info")) is not None

    def normalize_balance_response(self, response: Mapping[str, object]) -> Mapping[str, object]:
        """Rebuild the unified balance maps from the raw account row.

        CCXT copies ``available_balance`` into ``free`` for every currency —
        including non settle assets it does not apply to — and never sets
        ``used``. The settle currency row is rebuilt as
        ``free = available_balance`` / ``used = balance - available``; other
        currencies keep their spot balance fully free.
        """
        info = response.get("info")
        if not isinstance(info, Mapping):
            return response
        spot = info.get("spot_balances")
        if not isinstance(spot, list):
            return response
        settle = info.get("settle_currency")
        available = _decimal_or_none(info.get("available_balance"))
        free: dict[str, object] = {}
        used: dict[str, object] = {}
        total: dict[str, object] = {}
        for row in spot:
            if not isinstance(row, Mapping):
                continue
            currency = row.get("currency")
            if not isinstance(currency, str) or not currency:
                continue
            balance = _decimal_or_none(row.get("balance"))
            total[currency] = str(balance)
            if currency == settle:
                locked = min(max(balance - available, Decimal("0")), balance)
                free[currency] = str(balance - locked)
                used[currency] = str(locked)
            else:
                free[currency] = str(balance)
                used[currency] = "0"
        if not total:
            return response
        normalized = dict(response)
        normalized["free"] = free
        normalized["used"] = used
        normalized["total"] = total
        return normalized

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        """Cancel one order by client id across the book and algo spaces.

        The venue cancel accepts the venue ``order_id`` — book ``0x0101...``
        or algo ``0x0103...`` alike — which only the listings resolve, so the
        entry is found first. The ack reply carries no order row; the order
        is re-read through the listings afterwards.
        """
        adapter = self._adapter
        client = adapter._require_client()
        found = await self._find_entry(client, client_order_id)
        if found is None:
            raise OrderNotFoundError(client_order_id)
        order_id = found.get("id")
        symbol = found.get("symbol")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("GRVT order lookup returned no order id")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("GRVT order lookup returned no symbol")
        await adapter._call(
            "cancel_order",
            lambda: client.cancel_order(order_id, symbol, {}),
        )
        adapter._order_refs.pop(client_order_id, None)
        cached = self._cached_terminal(client_order_id)
        if cached is not None:
            return cached
        found = await self._find_entry(client, client_order_id)
        if found is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        return self.parse_order_result(
            found,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        cached = self._cached_terminal(client_order_id)
        if cached is not None:
            return cached
        adapter = self._adapter
        client = adapter._require_client()
        found = await self._find_entry(client, client_order_id)
        if found is None:
            return None
        return self.parse_order_result(
            found,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through the GRVT order listings."""
        adapter = self._adapter
        client = adapter._require_client()
        cached = self._cached_terminal(context.client_order_id)
        if cached is not None:
            return OrderResolution(kind=OrderResolutionKind.FOUND, result=cached)
        found = await self._find_entry(
            client,
            context.client_order_id,
            since=context.submitted_at,
        )
        if found is not None:
            return adapter._resolution_for(found, context.client_order_id)
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="GRVT open and history lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a snapshot only when the echoed client order id matches."""
        adapter = self._adapter
        client = adapter._require_client()
        found = await self._find_entry(
            client,
            context.client_order_id,
            since=context.submitted_at,
        )
        if found is None:
            return None
        echoed = entry_client_order_id(found, exchange_id="grvt")
        if echoed is not None and not is_same_client_order_id(
            echoed, context.client_order_id, exchange_id="grvt"
        ):
            return None
        return to_platform_order_snapshot(
            found, fallback_time=datetime.now(UTC), exchange_id="grvt"
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return every open order; GRVT lists book and algo orders together."""
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(None, None, None, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        return [entry for entry in response if isinstance(entry, Mapping)]

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch fills from ``fill_history`` and join them to known orders.

        Fill rows carry ``client_order_id`` verbatim — including for algo
        children, which echo the parent's id — so most trades resolve
        directly; the order id map covers rows whose id is absent.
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

        async def fetch_trades() -> Any:
            return await client.fetch_my_trades(None, since_ms, _HISTORY_LIMIT, {})

        trades = await adapter._call("fetch_my_trades", fetch_trades)
        if not isinstance(trades, (list, tuple)):
            raise PlatformError("CCXT fetch_my_trades did not return a list")
        trade_entries = [entry for entry in trades if isinstance(entry, Mapping)]
        if not trade_entries:
            return {}

        id_map = {platform_id: cid for cid, platform_id in adapter._order_refs.items()}
        open_entries = await self.fetch_open_entries(client)
        id_map.update(order_id_client_map(open_entries, exchange_id="grvt"))
        unresolved = any(
            trade_client_order_id(trade, exchange_id="grvt") is None
            and trade_order_id(trade) not in id_map
            for trade in trade_entries
        )
        if unresolved:
            history_entries = await self._history_entries(client, since_ms=since_ms)
            id_map.update(order_id_client_map(history_entries, exchange_id="grvt"))
        fills = adapter._translate_fills(client, trade_entries, id_map)
        # Fill rows echo the venue uint64 id; present the session UUID for
        # ids this adapter placed and keep the venue id otherwise.
        return {self._unified_cid(key) or key: rows for key, rows in fills.items()}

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
            trigger_bases=frozenset({TrailingBasis.LAST, TrailingBasis.MARK}),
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
        """Set or reprice protection on one GRVT net position.

        Each side is an independent sized reduce only trigger, so a
        reprice replaces only the sides whose price or basis changed; an
        unmentioned side keeps its resting order untouched. Only the LAST
        and MARK bases exist on this venue; any other requested basis is
        refused before current legs are touched.
        """
        if not self._protection_profile(instrument):
            return await super().modify_position_tpsl(
                instrument,
                position_id,
                take_profit=take_profit,
                stop_loss=stop_loss,
                trigger_basis=trigger_basis,
            )
        require_market_trigger(take_profit, "take_profit")
        require_market_trigger(stop_loss, "stop_loss")
        if trigger_basis is not None:
            # Raises for every basis but LAST/MARK, before any cancel runs.
            grvt_trigger_price_type(trigger_basis)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            await self._clear_all(client, symbol=symbol)
            raise OrderNotFoundError(position_id)
        assert entry is not None
        quantity = signed_position_quantity(entry)

        sides = await self._protection_sides(client, symbol=symbol)
        current_tp = sides.get("tp")
        current_sl = sides.get("sl")
        current_take_profit = current_tp.attachment if current_tp else None
        current_stop_loss = current_sl.attachment if current_sl else None
        take_profit_price = self.merged_protection_price(
            client, symbol, take_profit, current_take_profit
        )
        stop_loss_price = self.merged_protection_price(client, symbol, stop_loss, current_stop_loss)
        take_profit_basis = trigger_basis if take_profit is not None else _side_basis(current_tp)
        stop_loss_basis = trigger_basis if stop_loss is not None else _side_basis(current_sl)

        await self.validate_protection_prices(
            instrument,
            quantity,
            take_profit=take_profit if take_profit is not None else current_take_profit,
            stop_loss=stop_loss if stop_loss is not None else current_stop_loss,
            take_profit_basis=_effective_basis(take_profit_basis),
            stop_loss_basis=_effective_basis(stop_loss_basis),
        )

        cancelled: list[Mapping[str, object]] = []
        placements: list[tuple[str, str, TrailingBasis | None]] = []
        for kind, target_price, target_basis, current in (
            ("tp", take_profit_price, take_profit_basis, current_tp),
            ("sl", stop_loss_price, stop_loss_basis, current_sl),
        ):
            if target_price is None:
                if current is not None:
                    cancelled.extend(current.entries)
                continue
            current_price = (
                current.attachment.trigger_price if current and current.attachment else None
            )
            unchanged = (
                current is not None
                and current_price is not None
                and as_decimal(target_price, field="trigger price") == current_price
                and _effective_basis(target_basis) == _effective_basis(_side_basis(current))
            )
            if unchanged:
                continue
            if current is not None:
                cancelled.extend(current.entries)
            placements.append((kind, target_price, target_basis))
        if cancelled:
            await self._cancel_entries(client, cancelled)
            await adapter._await_owned_cancelled(
                lambda: self._remaining_entries(client, symbol=symbol, entries=cancelled)
            )
        for kind, leg_price, leg_basis in placements:
            await self._place_leg(
                client,
                symbol,
                position_id=position_id,
                quantity=quantity,
                kind=kind,
                trigger_price=leg_price,
                basis=leg_basis,
            )

    async def get_position_tpsl(
        self, instrument: Instrument, position_id: str
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read protection from the protective triggers on one position."""
        if not self._protection_profile(instrument):
            return await super().get_position_tpsl(instrument, position_id)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            return None
        sides = await self._protection_sides(client, symbol=symbol)
        return (
            sides["tp"].attachment if "tp" in sides else None,
            sides["sl"].attachment if "sl" in sides else None,
        )

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on one GRVT net position.

        Only the named sides are cancelled; the kept side keeps its resting
        protective trigger untouched. A flat position cancels every
        protective trigger on the instrument.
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
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        flat = entry is None or signed_position_quantity(entry) == 0
        sides = await self._protection_sides(client, symbol=symbol)
        to_cancel: list[Mapping[str, object]] = []
        if flat:
            for side in sides.values():
                to_cancel.extend(side.entries)
        else:
            if take_profit and "tp" in sides:
                to_cancel.extend(sides["tp"].entries)
            if stop_loss and "sl" in sides:
                to_cancel.extend(sides["sl"].entries)
        if not to_cancel:
            return
        await self._cancel_entries(client, to_cancel)
        await self._adapter._await_owned_cancelled(
            lambda: self._remaining_entries(client, symbol=symbol, entries=to_cancel)
        )

    # ------------------------------------------------------------------
    # Private lookups
    # ------------------------------------------------------------------

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        *,
        since: datetime | None = None,
    ) -> Mapping[str, object] | None:
        """Find one order by client id across the open and history listings.

        ``full/v1/order`` resolves neither algo orders nor reliably book
        orders by client id, so the listings are the only read surface. Open
        orders win over history; a reused client id in history resolves to
        the newest row.
        """
        open_entries = await self.fetch_open_entries(client)
        matches = [entry for entry in open_entries if _cid_matches(entry, client_order_id)]
        if matches:
            if len(matches) > 1:
                raise PlatformError(
                    "GRVT open orders returned multiple orders for one client order id"
                )
            self._remember_hint(client_order_id, matches[0])
            return matches[0]
        history = await self._history_entries(client, since_ms=self._history_since_ms(since))
        history_matches = [entry for entry in history if _cid_matches(entry, client_order_id)]
        if not history_matches:
            return None
        newest = max(
            history_matches,
            key=lambda entry: _create_time_ns(entry),
        )
        self._remember_hint(client_order_id, newest)
        return newest

    def _remember_hint(self, client_order_id: str, entry: Mapping[str, object]) -> None:
        symbol = entry.get("symbol")
        if isinstance(symbol, str) and symbol.strip():
            self._adapter._order_hints[client_order_id] = OrderHint(
                symbol=symbol, trigger=self.entry_is_trigger(entry)
            )
        echoed = entry_client_order_id(entry, exchange_id="grvt")
        if isinstance(echoed, str) and echoed.strip():
            self._cid_to_uuid[echoed.strip()] = client_order_id

    async def _history_entries(
        self, client: Any, *, since_ms: int | None
    ) -> list[Mapping[str, object]]:
        """Read ``order_history`` — the unified book plus algo listing."""

        async def fetch() -> Any:
            return await client.fetch_orders(None, since_ms, _HISTORY_LIMIT, {})

        response = await self._adapter._call("fetch_orders", fetch)
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_orders did not return a list")
        return [entry for entry in response if isinstance(entry, Mapping)]

    @staticmethod
    def _history_since_ms(reference: datetime | None) -> int | None:
        if reference is None:
            return None
        return max(0, int(reference.timestamp() * 1000) - _CLOSED_LOOKUP_MARGIN_MS)

    # ------------------------------------------------------------------
    # Position protection internals
    # ------------------------------------------------------------------

    def _protection_profile(self, instrument: Instrument) -> bool:
        """Whether the configured profile can carry position protection."""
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

        async def fetch_positions() -> Any:
            return await client.fetch_positions(None, {})

        page = await adapter._call("fetch_positions", fetch_positions)
        if not isinstance(page, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        matches: list[Mapping[str, object]] = []
        for entry in page:
            if not isinstance(entry, Mapping) or entry.get("symbol") != symbol:
                continue
            # The derived id qualifies the symbol with the subaccount; the
            # bare symbol form is accepted for entries read without one.
            if position_id not in (grvt_position_leg_id(entry), symbol):
                continue
            matches.append(entry)
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"GRVT returned multiple positions for id {position_id!r} on {symbol}"
            )
        return matches[0]

    async def _protection_entries(self, client: Any, *, symbol: str) -> list[Mapping[str, object]]:
        """Return every protective trigger resting on *symbol*."""
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(None, None, None, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        return [
            entry
            for entry in response
            if isinstance(entry, Mapping)
            and entry.get("symbol") == symbol
            and grvt_is_protection_entry(entry)
        ]

    async def _protection_sides(self, client: Any, *, symbol: str) -> dict[str, _ProtectionSide]:
        """Group the instrument's protective triggers by protection side."""
        entries = await self._protection_entries(client, symbol=symbol)
        sides: dict[str, _ProtectionSide] = {}
        for entry in entries:
            parsed = parse_grvt_protection_entry(entry)
            kind = "tp" if parsed.take_profit is not None else "sl"
            if kind in sides:
                raise PlatformError(
                    "GRVT reports more than one protective order for one protection side"
                )
            sides[kind] = _ProtectionSide(
                entries=[entry],
                attachment=parsed.take_profit or parsed.stop_loss,
                basis=parsed.take_profit_basis or parsed.stop_loss_basis,
            )
        return sides

    async def _cancel_entries(
        self,
        client: Any,
        entries: list[Mapping[str, object]],
    ) -> None:
        """Cancel resting orders by their venue ``order_id``."""
        adapter = self._adapter
        for entry in entries:
            order_id = entry.get("id")
            symbol = entry.get("symbol")
            if not isinstance(order_id, str) or not order_id.strip():
                raise PlatformError("GRVT protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("GRVT protective order has no symbol")

            async def cancel_one(venue_id: str = order_id, market_symbol: str = symbol) -> Any:
                return await client.cancel_order(venue_id, market_symbol, {})

            try:
                await adapter._call("cancel_order", cancel_one)
            except OrderNotFoundError:
                continue

    async def _remaining_entries(
        self,
        client: Any,
        *,
        symbol: str,
        entries: list[Mapping[str, object]],
    ) -> list[Mapping[str, object]]:
        """Return which of *entries* the venue still reports as open."""
        remaining = await self._protection_entries(client, symbol=symbol)
        wanted = {entry.get("id") for entry in entries}
        return [entry for entry in remaining if entry.get("id") in wanted]

    async def _clear_all(self, client: Any, *, symbol: str) -> None:
        """Cancel every protective trigger on *symbol*."""
        owned = await self._protection_entries(client, symbol=symbol)
        if not owned:
            return
        await self._cancel_entries(client, owned)
        await self._adapter._await_owned_cancelled(
            lambda: self._protection_entries(client, symbol=symbol)
        )

    async def _place_leg(
        self,
        client: Any,
        symbol: str,
        *,
        position_id: str,
        quantity: Decimal,
        kind: str,
        trigger_price: str,
        basis: TrailingBasis | None,
    ) -> None:
        """Place one sized reduce only trigger for *kind* (``tp`` or ``sl``).

        The venue rejects ``close_position`` orders from API clients
        (error 2117), so the leg is a market on trigger order sized to the
        position quantity with ``reduceOnly`` set; the venue clamps or
        rejects an oversized leg when the position shrinks. Order side
        opposes the position; the venue's position relative trigger type
        falls out of the side and direction pair — ``ascending`` on a buy
        and ``descending`` on a sell are ``STOP_LOSS``, the opposite
        pairing is ``TAKE_PROFIT``. The deterministic client id carries the
        ``2**63`` protection high bit so reads can tell owned legs apart.
        """
        if quantity == 0:
            raise PlatformError("a protective order needs a non zero position quantity")
        adapter = self._adapter
        long = quantity > 0
        side = "sell" if long else "buy"
        is_stop = kind == "sl"
        direction = "ascending" if (side == "buy") == is_stop else "descending"
        amount = adapter._format_amount(client, symbol, abs(quantity))
        take_profit_price = trigger_price if kind == "tp" else None
        stop_loss_price = trigger_price if kind == "sl" else None
        client_order_id, _other = grvt_protection_client_order_ids(
            position_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_type=_basis_text(basis if kind == "tp" else None),
            stop_loss_type=_basis_text(basis if kind == "sl" else None),
        )
        leg_id = client_order_id if kind == "tp" else _other
        if leg_id is None:
            raise PlatformError("GRVT protective order id could not be derived")
        params: dict[str, object] = {
            "clientOrderId": leg_id,
            "triggerPrice": trigger_price,
            "triggerDirection": direction,
            "reduceOnly": True,
        }
        trigger_by = grvt_trigger_price_type(basis)
        if trigger_by is not None:
            params["triggerPriceType"] = trigger_by

        async def place() -> Any:
            return await client.create_order(symbol, "market", side, amount, None, params)

        response = await adapter._call("place_order", place)
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT create_order response placed no protective order")


def _trigger_metadata(info: object) -> Mapping[str, object] | None:
    """Return the venue ``tpsl`` block when *info* carries a live trigger."""
    if not isinstance(info, Mapping):
        return None
    metadata = info.get("metadata")
    if not isinstance(metadata, Mapping):
        return None
    trigger = metadata.get("trigger")
    if not isinstance(trigger, Mapping):
        return None
    trigger_type = trigger.get("trigger_type")
    if not isinstance(trigger_type, str) or trigger_type.strip().upper() in (
        "",
        _UNSPECIFIED_TRIGGER,
    ):
        return None
    tpsl = trigger.get("tpsl")
    return tpsl if isinstance(tpsl, Mapping) else trigger


def _cid_matches(entry: Mapping[str, object], client_order_id: str) -> bool:
    """Whether *entry* echoes the client order id being looked up.

    The venue stores the uint64 encoding of the unified id, so the query is
    encoded before comparing; an already numeric id (a re-keyed record)
    passes through unchanged.
    """
    echoed = entry_client_order_id(entry, exchange_id="grvt")
    if not isinstance(echoed, str) or not echoed.strip():
        return False
    try:
        expected = to_grvt_client_order_id(client_order_id)
    except InvalidOrderError:
        return echoed == client_order_id
    return echoed.strip() == expected


def _create_time_ns(entry: Mapping[str, object]) -> int:
    """Return the venue ``create_time`` nanoseconds for newest-first picks."""
    info = entry.get("info")
    metadata = info.get("metadata") if isinstance(info, Mapping) else None
    raw = metadata.get("create_time") if isinstance(metadata, Mapping) else None
    if isinstance(raw, str) and raw.isdigit():
        return int(raw)
    if isinstance(raw, int):
        return raw
    return 0


def _side_basis(side: _ProtectionSide | None) -> TrailingBasis | None:
    return side.basis if side is not None else None


def _effective_basis(basis: TrailingBasis | None) -> TrailingBasis:
    """Return the basis a leg actually trades on; the venue default is LAST."""
    return basis if basis is not None else TrailingBasis.LAST


def _basis_text(basis: TrailingBasis | None) -> str | None:
    """Return the trigger basis hashed into a protection id."""
    if basis is None:
        return None
    return grvt_trigger_price_type(basis)


def _decimal_or_none(value: object) -> Decimal:
    if value is None or value == "":
        return Decimal("0")
    try:
        return as_decimal(value, field="balance")
    except ValueError:
        return Decimal("0")
