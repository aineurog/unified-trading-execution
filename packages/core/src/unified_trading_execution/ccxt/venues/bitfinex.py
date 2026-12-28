"""Bitfinex linear swap behavior.

Bitfinex futures run on the production API host; paper trading is a set of
``TEST*`` margined pairs (``tTESTBTCF0:TESTUSDTF0``) reached with paper
sub-account keys, so the ``live`` profile environment is the honest label —
there is no separate sandbox URL. Margin balances live in the ``margin``
wallet; derivative currency codes end in ``F0``.

Orders are a single space. ``cid`` is a JSON integer the venue echoes on
order rows (index 2), trade rows (index 11), and position metadata; the
``--cid`` probe verified the venue accepts ``cid <= 2**45`` and rejects
anything above, so unified UUIDs are sent as the decimal form of 44 bits of
their SHA-256 through ``to_bitfinex_client_order_id``. Order rows
are positional lists whose lifecycle text sits at index 13 (``ACTIVE``,
``EXECUTED @ px(amt)``, ``IOC CANCELED``, ``RSN_*``); ccxt leaves ``filled``
unset and maps trigger types lossily, so every entry is normalized from the
raw row before translation. ``STOP`` is a market on trigger order; the venue
rejects ``STOP LIMIT`` on every tested variant, and ``IOC``/``FOK`` are order
types that require a price and never rest.

Positions carry a stable venue id at row index 11 with ``mts_create`` at 12,
so the unified ``id``/``timestamp`` fields are authoritative and REST
``fetch_positions`` is the position source — the private WS pushes position
events (``pn``/``pu``/``pc``) that ccxt does not surface, so no position
stream is claimed.

Position protection has no venue endpoint: it is expressed as owned reduce
only orders — a market on trigger ``STOP`` for the stop loss and a resting
reduce only ``LIMIT`` for the take profit (the venue's only trigger primitive
fires on the adverse side, so a profit target cannot be a stop). Their
``ute<hash>`` client ids hash into the venue ``cid`` space with the ``2**44``
flag bit set, which regular ids never reach, so venue echoes are recognized
by magnitude alone. Triggers fire on the last price.

Verified on paper trading; see ``not_push/ccxt/BITFINEX_FINDINGS.md``.
"""

from __future__ import annotations

import asyncio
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
from unified_trading_execution.ccxt.markets import (
    CcxtPrecisionMode,
    coerce_precision_mode,
    parse_instrument_spec,
)
from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import (
    CcxtOrderRequest,
    entry_client_order_id,
    is_same_client_order_id,
    to_bitfinex_client_order_id,
)
from unified_trading_execution.ccxt.profiles import CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    bitfinex_is_protection_entry,
    bitfinex_protection_client_order_ids,
    parse_bitfinex_protection_entry,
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
    PlatformError,
)
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderStatus,
    OrderType,
)
from unified_trading_execution.types.instrument import Instrument, InstrumentSpec
from unified_trading_execution.types.order import (
    OrderRecord,
    OrderRecoveryContext,
    OrderResolution,
    OrderResolutionKind,
    OrderResult,
    PlatformOrderSnapshot,
    TpSlAttachment,
    UnifiedOrder,
)

if TYPE_CHECKING:
    from unified_trading_execution.ccxt.adapter import CcxtAdapter

_CLOSED_LOOKUP_MARGIN_MS = 3_600_000
# ``orders/hist`` indexes terminal transitions with a lag, so a cancel or
# fill read back immediately after the fact can miss the listing. Terminal
# results parsed this session are served from a short lived cache until the
# history listing catches up.
_TERMINAL_CACHE_TTL_SEC = 900.0
_ORDERS_HISTORY_LIMIT = 2500
_TRADES_PAGE_LIMIT = 1000
_TRADES_MAX_PAGES = 20
# Cancel read back: the venue propagates a cancel lazily — the open listing
# can keep reporting ACTIVE briefly and ``orders/hist`` indexes the terminal
# row tens of seconds later (verified on paper). Poll until terminal.
_CANCEL_READBACK_TIMEOUT_SEC = 60.0
_CANCEL_POLL_INTERVAL_SEC = 1.0
_TERMINAL_STATUSES = frozenset({OrderStatus.FILLED, OrderStatus.CANCELLED, OrderStatus.REJECTED})

# Raw order row indexes (verified against the live ``on``/``oc`` pushes and
# the REST order listings).
_ROW_CID = 2
_ROW_SYMBOL = 3
_ROW_MTS_UPDATE = 5
_ROW_AMOUNT_REMAINING = 6
_ROW_AMOUNT_ORIGINAL = 7
_ROW_TYPE = 8
_ROW_FLAGS = 12
_ROW_STATUS = 13
_ROW_PRICE = 16
_ROW_AVG_PRICE = 17
_ROW_AUX_PRICE = 19

_FLAG_REDUCE_ONLY = 1024
_FLAG_POST_ONLY = 4096

_TRIGGER_BASE_TYPES = frozenset({"STOP", "STOP LIMIT"})

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _ProtectionSide:
    """One side of a position's owned protection, with its venue entries."""

    entries: list[Mapping[str, object]]
    attachment: TpSlAttachment | None
    basis: TrailingBasis | None


class BitfinexLinearSwapBehavior(VenueBehavior):
    """Bitfinex USDT margined perpetual swaps on the paper trading host."""

    def __init__(self, adapter: CcxtAdapter) -> None:
        super().__init__(adapter)
        # Venue decimal ``cid`` -> unified UUID for orders this session placed.
        self._cid_to_uuid: dict[str, str] = {}
        self._terminal_cache: dict[str, tuple[float, OrderResult]] = {}
        self._orphan_tasks: set[asyncio.Task[None]] = set()
        # ``watch_orders`` resolves the whole order cache on every push, so a
        # terminal protection row is re-delivered until it ages out; each
        # venue order id triggers the orphan sweep at most once.
        self._orphan_fired: set[str] = set()

    # ------------------------------------------------------------------
    # Client order id shape
    # ------------------------------------------------------------------

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        venue_id = to_bitfinex_client_order_id(client_order_id)
        self._cid_to_uuid[venue_id] = client_order_id
        return venue_id

    def build_order_request(
        self,
        order: UnifiedOrder,
        *,
        symbol: str,
        amount: str,
        price: str | None,
        stop_price: str | None,
    ) -> CcxtOrderRequest:
        """Register the cid mapping before the order can push a stream row.

        ``on``/``oc`` pushes can arrive before the create response is parsed,
        so the venue decimal must already resolve to the session UUID by the
        time the request is built.
        """
        if order.client_order_id is not None:
            self.to_venue_client_order_id(order.client_order_id)
        return super().build_order_request(
            order, symbol=symbol, amount=amount, price=price, stop_price=stop_price
        )

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def declared_order_types(self) -> frozenset[OrderType]:
        """The venue rejects ``STOP LIMIT``; trailing has no unified type."""
        return frozenset({OrderType.MARKET, OrderType.LIMIT, OrderType.STOP})

    def prepare_markets(self, client: Any) -> None:
        """Scope ``fetch_balance`` to the derivatives margin wallet.

        ccxt defaults ``type`` to ``exchange``; ``derivatives`` maps to the
        ``margin`` wallet and filters the ``F0``-settled derivative codes.
        """
        original = client.fetch_balance

        async def _fetch_derivative_balance(params: Any = None) -> Any:
            if params:
                return await original(params)
            return await original({"type": "derivatives"})

        client.fetch_balance = _fetch_derivative_balance

    async def prepare_streams(self, client: Any) -> None:
        """Scope ``watch_balance`` to the margin wallet.

        The private ``ws``/``wu`` pushes cover every wallet type; ccxt routes
        them by the ``wallet`` param, and ``margin`` is the derivatives
        wallet the swap profile reconciles.
        """
        original = client.watch_balance

        async def _watch_margin_balance(params: Any = None) -> Any:
            return await original({"wallet": "margin"})

        client.watch_balance = _watch_margin_balance

    def supports_position_stream(self) -> bool:
        """ccxt surfaces no position channel; REST ``fetch_positions`` is authoritative."""
        return False

    async def instrument_spec(
        self,
        client: Any,
        market: Mapping[str, object],
        *,
        precision_mode: object,
        market_type: CcxtMarketType,
    ) -> InstrumentSpec:
        """Resolve the venue's significant digit precision to fixed steps.

        ccxt reports ``precisionMode = SIGNIFICANT_DIGITS``: amounts are 8
        decimal places (``amount_to_precision`` forces ``DECIMAL_PLACES``)
        while prices carry 5 significant digits truncated to 8 decimals, so
        the price step depends on magnitude. The step is resolved against the
        live last price and the spec is built through the shared parser with
        decimal place precision.
        """
        mode = coerce_precision_mode(precision_mode)
        if mode is not CcxtPrecisionMode.SIGNIFICANT_DIGITS:
            return await super().instrument_spec(
                client,
                market,
                precision_mode=precision_mode,
                market_type=market_type,
            )
        precision = market.get("precision")
        if not isinstance(precision, Mapping):
            raise PlatformError(f"Bitfinex market is missing precision: {market.get('symbol')!r}")
        amount_decimals = precision.get("amount")
        sig_digits = precision.get("price")
        if (
            isinstance(amount_decimals, bool)
            or not isinstance(amount_decimals, int)
            or amount_decimals < 0
        ):
            raise PlatformError(
                f"Bitfinex market has an invalid amount precision: {amount_decimals!r}"
            )
        if isinstance(sig_digits, bool) or not isinstance(sig_digits, int) or sig_digits <= 0:
            raise PlatformError(f"Bitfinex market has an invalid price precision: {sig_digits!r}")
        symbol = market.get("symbol")
        if not isinstance(symbol, str):
            raise PlatformError("Bitfinex market is missing its unified symbol")
        ticker = await client.fetch_ticker(symbol)
        last = ticker.get("last") or ticker.get("close")
        try:
            price = as_decimal(last, field="ticker.last")
        except ValueError as exc:
            raise PlatformError(
                f"Bitfinex ticker for {symbol!r} has no usable price: {last!r}"
            ) from exc
        if price <= 0:
            raise PlatformError(f"Bitfinex ticker for {symbol!r} has a non positive price")
        # ``adjusted`` is floor(log10(price)); significant digits leave
        # ``sig_digits - digits_before_point`` decimals, capped by the
        # venue's 8 decimal truncation. Negative values mean the venue step
        # is a multiple of ten, expressed as a tick above one.
        price_decimals = min(8, sig_digits - price.copy_abs().adjusted() - 1)
        patched = dict(market)
        patched["precision"] = {"amount": amount_decimals, "price": max(0, price_decimals)}
        spec = parse_instrument_spec(
            patched,
            precision_mode=CcxtPrecisionMode.DECIMAL_PLACES,
            market_type=market_type,
        )
        if price_decimals < 0:
            spec = replace(spec, tick_size=Decimal(1).scaleb(-price_decimals))
        return spec

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry is a resting market on trigger order."""
        info = entry.get("info")
        if not isinstance(info, list) or len(info) <= _ROW_TYPE:
            return False
        raw_type = info[_ROW_TYPE]
        if not isinstance(raw_type, str):
            return False
        base = raw_type.strip().removeprefix("EXCHANGE ").strip().upper()
        return base in _TRIGGER_BASE_TYPES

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
        """Parse one normalized order row and remember terminal states."""
        entry = _normalized_order_entry(entry)
        echoed = entry_client_order_id(entry, exchange_id="bitfinex")
        if isinstance(echoed, str) and echoed.strip():
            self._cid_to_uuid[echoed.strip()] = client_order_id
        result = super().parse_order_result(
            entry, client_order_id=client_order_id, fallback_time=fallback_time
        )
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
        if bitfinex_is_protection_entry(entry):
            return None
        record = translate_open_order(
            _normalized_order_entry(entry),
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="bitfinex",
        )
        return self._with_unified_cid(record)

    def translate_stream_order(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one streamed order with the REST translator."""
        if bitfinex_is_protection_entry(entry):
            return None
        record = order_from_stream(
            _normalized_order_entry(entry),
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="bitfinex",
        )
        return self._with_unified_cid(record)

    def resolve_fill_client_order_id(
        self,
        trade: Mapping[str, object],
        id_map: Mapping[str, str],
    ) -> str:
        """File a fill under the session UUID when the venue echoes its cid.

        Private trade rows carry ``cid`` at index 11 as the venue decimal;
        the session map substitutes the UUID for ids this adapter placed.
        Unknown venue ids fall through to the shared order id join.
        """
        info = trade.get("info")
        if isinstance(info, list) and len(info) >= 12:
            raw_cid = info[11]
            if isinstance(raw_cid, int) and not isinstance(raw_cid, bool):
                unified = self._cid_to_uuid.get(str(raw_cid))
                if unified is not None:
                    return unified
            elif isinstance(raw_cid, str) and raw_cid.strip().isdigit():
                unified = self._cid_to_uuid.get(raw_cid.strip())
                if unified is not None:
                    return unified
        return super().resolve_fill_client_order_id(trade, id_map)

    def _with_unified_cid(self, record: OrderRecord | None) -> OrderRecord | None:
        """Substitute the session UUID for a venue decimal client id."""
        if record is None:
            return None
        unified = self._cid_to_uuid.get(record.client_order_id)
        if unified is None or unified == record.client_order_id:
            return record
        return replace(record, client_order_id=unified, correlation_id=unified)

    def note_stream_order(self, entry: Mapping[str, object]) -> None:
        """Cancel sibling protection legs once one fills the position flat.

        Bitfinex has no OCO (``price_oco_stop`` is rejected on every probed
        shape), so a filled take profit or stop loss leaves its sibling
        resting. When the position is flat the leftover leg can only fire
        into a rejection — or worse, into a later position on the same
        instrument — so it is cancelled as soon as the venue reports the
        leg's terminal fill. Protection legs never reach the order mirror,
        so the raw ``EXECUTED`` row status is read here directly.
        """
        if not bitfinex_is_protection_entry(entry):
            return
        info = entry.get("info")
        status_text = (
            info[_ROW_STATUS] if isinstance(info, list) and len(info) > _ROW_STATUS else None
        )
        if not isinstance(status_text, str) or not status_text.startswith("EXECUTED"):
            return
        order_id = info[0] if isinstance(info, list) and info else None
        key = str(order_id) if order_id is not None else None
        if key is not None:
            if key in self._orphan_fired:
                return
            self._orphan_fired.add(key)
        symbol = entry.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(self._cancel_orphaned_legs(symbol.strip()))
        self._orphan_tasks.add(task)
        task.add_done_callback(self._orphan_tasks.discard)

    async def _cancel_orphaned_legs(self, symbol: str) -> None:
        """Drop every resting protection leg on *symbol* when it is flat."""
        adapter = self._adapter
        client = adapter._client
        if client is None:
            return
        try:
            # The position row can lag the terminal order push by a moment.
            await asyncio.sleep(1.0)
            page = await self.fetch_position_entries(client)
            for position in page:
                if position.get("symbol") != symbol:
                    continue
                if signed_position_quantity(position) != 0:
                    return
            await self._clear_all(client, symbol=symbol)
        except Exception:
            logger.exception("Bitfinex orphaned protection cleanup failed for %s", symbol)

    def normalize_balance_response(self, response: Mapping[str, object]) -> Mapping[str, object]:
        """Rebuild ``used`` as ``total - free`` on the margin wallet.

        ccxt's v2 wallet read reports ``total`` and ``free`` (the available
        balance) but never ``used``, so the shared parser would see locked
        margin as unallocated. The same rebuild applies to stream rows.
        """
        return _rebalance_used(response)

    def normalize_balance_entry(self, entry: Mapping[str, object]) -> Mapping[str, object]:
        return _drop_unknown_free(_rebalance_used(entry))

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        """Cancel one order by venue id, then re-read it from the listings."""
        adapter = self._adapter
        client = adapter._require_client()
        found = await self._find_entry(client, client_order_id)
        if found is None:
            raise OrderNotFoundError(client_order_id)
        order_id = found.get("id")
        symbol = found.get("symbol")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("Bitfinex order lookup returned no order id")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("Bitfinex order lookup returned no symbol")
        await adapter._call(
            "cancel_order",
            lambda: client.cancel_order(order_id, symbol, {}),
        )
        adapter._order_refs.pop(client_order_id, None)
        cached = self._cached_terminal(client_order_id)
        if cached is not None:
            return cached
        # The venue accepts the cancel immediately but propagates it lazily:
        # the open listing can keep showing ACTIVE for a couple of seconds
        # and ``orders/hist`` indexes the terminal row tens of seconds later.
        # Poll until the re-read reaches a terminal status; the parsed
        # terminal result also feeds the session cache that serves the
        # cancel read back.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _CANCEL_READBACK_TIMEOUT_SEC
        last: OrderResult | None = None
        while loop.time() < deadline:
            found = await self._find_entry(client, client_order_id)
            if found is not None:
                result = self.parse_order_result(
                    found,
                    client_order_id=client_order_id,
                    fallback_time=datetime.now(UTC),
                )
                if result.status in _TERMINAL_STATUSES:
                    return result
                last = result
            await asyncio.sleep(_CANCEL_POLL_INTERVAL_SEC)
        if last is not None:
            return last
        raise OrderNotFoundError(
            f"Order {client_order_id} was cancelled but could not be re-queried"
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
        """Resolve an outstanding submission through the order listings."""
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
            detail="Bitfinex open and history lookups returned no matching order",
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
        echoed = entry_client_order_id(found, exchange_id="bitfinex")
        if echoed is not None and not is_same_client_order_id(
            echoed, context.client_order_id, exchange_id="bitfinex"
        ):
            return None
        return to_platform_order_snapshot(
            _normalized_order_entry(found),
            fallback_time=datetime.now(UTC),
            exchange_id="bitfinex",
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_position_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return position entries with ``contracts`` patched from the raw row.

        ccxt's ``parse_position`` leaves ``contracts`` unset for Bitfinex;
        the signed amount at row index 2 carries the base quantity, so each
        entry is copied with ``contracts`` set to its absolute value. The
        shared parser derives side and quantity from it.
        """
        response = await self._adapter._call(
            "fetch_positions",
            lambda: client.fetch_positions(None, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        patched: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                continue
            info = entry.get("info")
            amount = info[2] if isinstance(info, list) and len(info) > 2 else None
            contracts = _abs_amount(amount) if amount is not None else Decimal(0)
            patched.append({**entry, "contracts": str(contracts)})
        return patched

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return every open order; Bitfinex lists one space unpaginated."""
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(None, None, None, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        return [entry for entry in response if isinstance(entry, Mapping)]

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch private trades and group them by the client order id they join to.

        Trade rows carry ``cid`` at index 11 verbatim, so most trades resolve
        directly; the order id map covers rows whose cid is absent. Fill keys
        are venue decimals — ids this adapter placed are re-keyed to the
        session UUID afterwards.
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

        trade_entries = await self._trade_entries(client, since_ms=since_ms)
        if not trade_entries:
            return {}

        id_map = {platform_id: cid for cid, platform_id in adapter._order_refs.items()}
        open_entries = await self.fetch_open_entries(client)
        id_map.update(order_id_client_map(open_entries, exchange_id="bitfinex"))
        unresolved = any(
            trade_client_order_id(trade, exchange_id="bitfinex") is None
            and trade_order_id(trade) not in id_map
            for trade in trade_entries
        )
        if unresolved:
            history_entries = await self._history_entries(
                client, since_ms=self._history_since_ms(since)
            )
            id_map.update(order_id_client_map(history_entries, exchange_id="bitfinex"))
        fills = adapter._translate_fills(client, trade_entries, id_map)
        # Trade rows echo the venue decimal cid; present the session UUID
        # for ids this adapter placed and keep the venue id otherwise.
        return {
            self._cid_to_uuid.get(key, key) if key.isdigit() else key: rows
            for key, rows in fills.items()
        }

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
            trigger_bases=frozenset({TrailingBasis.LAST}),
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
        """Set or reprice protection on one Bitfinex net position.

        Each side is an independent sized reduce only order, so a reprice
        replaces only the sides whose price changed; an unmentioned side
        keeps its resting order untouched. The venue triggers on the last
        price only; any other requested basis is refused before current legs
        are touched.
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
        if trigger_basis is not None and trigger_basis is not TrailingBasis.LAST:
            raise InvalidOrderError(
                f"Bitfinex triggers on the last price only; basis {trigger_basis.value!r} "
                "is not supported"
            )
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

        await self.validate_protection_prices(
            instrument,
            quantity,
            take_profit=take_profit if take_profit is not None else current_take_profit,
            stop_loss=stop_loss if stop_loss is not None else current_stop_loss,
            take_profit_basis=TrailingBasis.LAST,
            stop_loss_basis=TrailingBasis.LAST,
        )

        cancelled: list[Mapping[str, object]] = []
        placements: list[tuple[str, str]] = []
        for kind, target_price, current in (
            ("tp", take_profit_price, current_tp),
            ("sl", stop_loss_price, current_sl),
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
            )
            if unchanged:
                continue
            if current is not None:
                cancelled.extend(current.entries)
            placements.append((kind, target_price))
        if cancelled:
            await self._cancel_entries(client, cancelled)
            await adapter._await_owned_cancelled(
                lambda: self._remaining_entries(client, symbol=symbol, entries=cancelled)
            )
        for kind, leg_price in placements:
            await self._place_leg(
                client,
                symbol,
                position_id=position_id,
                quantity=quantity,
                kind=kind,
                trigger_price=leg_price,
            )

    async def get_position_tpsl(
        self, instrument: Instrument, position_id: str
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read protection from the owned reduce only orders on one position."""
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
        """Clear the named protection sides on one Bitfinex net position.

        Only the named sides are cancelled; the kept side keeps its resting
        order untouched. A flat position cancels every protective order on
        the instrument.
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

        ``cid`` is the only client id echo and it is reliable on every row,
        so the listings are scanned directly. Open orders win over history;
        a reused client id in history resolves to the newest row.
        """
        venue_id = self.to_venue_client_order_id(client_order_id)
        open_entries = await self.fetch_open_entries(client)
        matches = [entry for entry in open_entries if _cid_matches(entry, venue_id)]
        if matches:
            if len(matches) > 1:
                raise PlatformError(
                    "Bitfinex open orders returned multiple orders for one client order id"
                )
            self._remember_hint(client_order_id, matches[0])
            return matches[0]
        history = await self._history_entries(client, since_ms=self._history_since_ms(since))
        history_matches = [entry for entry in history if _cid_matches(entry, venue_id)]
        if not history_matches:
            return None
        newest = max(
            history_matches,
            key=lambda entry: _row_timestamp(entry),
        )
        self._remember_hint(client_order_id, newest)
        return newest

    def _remember_hint(self, client_order_id: str, entry: Mapping[str, object]) -> None:
        symbol = entry.get("symbol")
        if isinstance(symbol, str) and symbol.strip():
            self._adapter._order_hints[client_order_id] = OrderHint(
                symbol=symbol, trigger=self.entry_is_trigger(entry)
            )
        echoed = entry_client_order_id(entry, exchange_id="bitfinex")
        if isinstance(echoed, str) and echoed.strip():
            self._cid_to_uuid[echoed.strip()] = client_order_id

    async def _history_entries(
        self, client: Any, *, since_ms: int | None
    ) -> list[Mapping[str, object]]:
        """Read ``orders/hist`` — the closed and canceled order listing."""
        response = await self._adapter._call(
            "fetch_closed_orders",
            lambda: client.fetch_closed_orders(None, since_ms, _ORDERS_HISTORY_LIMIT, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_closed_orders did not return a list")
        return [entry for entry in response if isinstance(entry, Mapping)]

    async def _trade_entries(
        self, client: Any, *, since_ms: int | None
    ) -> list[Mapping[str, object]]:
        """Read ``trades/hist`` pages newest first until *since_ms* is covered."""
        entries: list[Mapping[str, object]] = []
        end_ms: int | None = None
        for _ in range(_TRADES_MAX_PAGES):
            params: dict[str, object] = {} if end_ms is None else {"end": end_ms}

            async def fetch_trades(page_params: dict[str, object] = params) -> Any:
                return await client.fetch_my_trades(None, since_ms, _TRADES_PAGE_LIMIT, page_params)

            response = await self._adapter._call("fetch_my_trades", fetch_trades)
            if not isinstance(response, (list, tuple)):
                raise PlatformError("CCXT fetch_my_trades did not return a list")
            page = [entry for entry in response if isinstance(entry, Mapping)]
            if not page:
                break
            entries.extend(page)
            if len(page) < _TRADES_PAGE_LIMIT:
                break
            oldest = min(
                (_row_timestamp(entry) for entry in page),
                default=None,
            )
            if oldest is None or (since_ms is not None and oldest <= since_ms):
                break
            end_ms = oldest - 1
        return entries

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
        """Return the raw position entry for *position_id*, or ``None``.

        Goes through :meth:`fetch_position_entries` so ``contracts`` is
        patched from the raw row before ``signed_position_quantity`` reads it.
        """
        page = await self.fetch_position_entries(client)
        if not isinstance(page, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        matches: list[Mapping[str, object]] = []
        for entry in page:
            if entry.get("symbol") != symbol:
                continue
            if position_id not in (entry.get("id"), symbol):
                continue
            matches.append(entry)
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"Bitfinex returned multiple positions for id {position_id!r} on {symbol}"
            )
        return matches[0]

    async def _protection_entries(self, client: Any, *, symbol: str) -> list[Mapping[str, object]]:
        """Return every owned protective order resting on *symbol*."""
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
            and bitfinex_is_protection_entry(entry)
        ]

    async def _protection_sides(self, client: Any, *, symbol: str) -> dict[str, _ProtectionSide]:
        """Group the instrument's protective orders by protection side."""
        entries = await self._protection_entries(client, symbol=symbol)
        sides: dict[str, _ProtectionSide] = {}
        for entry in entries:
            parsed = parse_bitfinex_protection_entry(entry)
            kind = "tp" if parsed.take_profit is not None else "sl"
            if kind in sides:
                raise PlatformError(
                    "Bitfinex reports more than one protective order for one protection side"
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
                raise PlatformError("Bitfinex protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("Bitfinex protective order has no symbol")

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
        """Cancel every protective order on *symbol*."""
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
    ) -> None:
        """Place one sized reduce only order for *kind* (``tp`` or ``sl``).

        The stop loss is a market on trigger ``STOP`` order; the take profit
        is a resting reduce only ``LIMIT`` order at the target price — the
        venue's only trigger primitive fires on the adverse side, so a profit
        target cannot be a stop. Order side opposes the position and
        ``reduceOnly`` (flag 1024) keeps the leg from flipping it. The
        deterministic ``ute<hash>`` client id hashes into the venue ``cid``
        space with the ``2**44`` protection bit set.
        """
        if quantity == 0:
            raise PlatformError("a protective order needs a non zero position quantity")
        adapter = self._adapter
        long = quantity > 0
        side = "sell" if long else "buy"
        amount = adapter._format_amount(client, symbol, abs(quantity))
        take_profit_price = trigger_price if kind == "tp" else None
        stop_loss_price = trigger_price if kind == "sl" else None
        take_profit_id, stop_loss_id = bitfinex_protection_client_order_ids(
            position_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
        )
        leg_id = take_profit_id if kind == "tp" else stop_loss_id
        if leg_id is None:
            raise PlatformError("Bitfinex protective order id could not be derived")
        venue_cid = to_bitfinex_client_order_id(leg_id)
        self._cid_to_uuid[venue_cid] = leg_id
        params: dict[str, object] = {
            "clientOrderId": int(venue_cid),
            "reduceOnly": True,
        }
        if kind == "sl":
            params["triggerPrice"] = trigger_price

            async def place() -> Any:
                return await client.create_order(symbol, "market", side, amount, None, params)
        else:

            async def place() -> Any:
                return await client.create_order(
                    symbol, "limit", side, amount, trigger_price, params
                )

        await adapter._call("create_order", place)


# ---------------------------------------------------------------------------
# Module helpers
# ---------------------------------------------------------------------------


def _normalized_order_entry(entry: Mapping[str, object]) -> Mapping[str, object]:
    """Return *entry* with the order fields ccxt leaves unset or lossy.

    Bitfinex order rows are positional lists; the raw row at ``info`` is
    authoritative for quantity (``amount_orig - amount``), order type
    (``LIMIT``/``MARKET``/``IOC``/``FOK``/``STOP``/...), flags, trigger and
    limit prices. ccxt reports ``filled=None``, no unified ``triggerPrice``
    for non ``EXCHANGE`` stops, and the worst price bound as ``price`` on
    market orders, so every field the shared translators read is rewritten
    here. Entries without a recognizable order row pass through unchanged.
    """
    info = entry.get("info")
    if (
        not isinstance(info, list)
        or len(info) <= _ROW_AUX_PRICE
        or not isinstance(info[_ROW_SYMBOL], str)
    ):
        return entry
    normalized = dict(entry)

    orig = _abs_amount(info[_ROW_AMOUNT_ORIGINAL])
    remaining = _abs_amount(info[_ROW_AMOUNT_REMAINING])
    normalized["amount"] = str(orig)
    normalized["remaining"] = str(remaining)
    normalized["filled"] = str(max(orig - remaining, Decimal(0)))

    flags = info[_ROW_FLAGS]
    flag_value = flags if isinstance(flags, int) and not isinstance(flags, bool) else 0
    normalized["reduceOnly"] = bool(flag_value & _FLAG_REDUCE_ONLY)
    normalized["postOnly"] = bool(flag_value & _FLAG_POST_ONLY)

    raw_type = info[_ROW_TYPE]
    base_type = (
        raw_type.strip().removeprefix("EXCHANGE ").strip().upper()
        if isinstance(raw_type, str)
        else ""
    )
    raw_price = info[_ROW_PRICE]
    aux_price = info[_ROW_AUX_PRICE]
    trigger_price = raw_price
    if base_type == "STOP":
        normalized["type"] = "market"
        normalized["triggerPrice"] = trigger_price
        normalized["price"] = None
        normalized["timeInForce"] = "GTC"
    elif base_type == "STOP LIMIT":
        normalized["type"] = "limit"
        normalized["triggerPrice"] = trigger_price
        normalized["price"] = aux_price
        normalized["timeInForce"] = "GTC"
    elif base_type == "MARKET":
        normalized["type"] = "market"
        normalized["triggerPrice"] = None
        normalized["price"] = None
        normalized["timeInForce"] = "GTC"
    elif base_type == "LIMIT":
        normalized["type"] = "limit"
        normalized["triggerPrice"] = None
        normalized["price"] = raw_price
        normalized["timeInForce"] = "GTC"
    elif base_type in ("IOC", "FOK"):
        normalized["type"] = "limit"
        normalized["triggerPrice"] = None
        normalized["price"] = raw_price
        normalized["timeInForce"] = base_type
    else:
        # Unknown or venue internal type (for example ``TRAILING STOP``
        # variants the unified model cannot express): fail closed so the
        # shared translator rejects the entry instead of guessing.
        normalized["type"] = None
        normalized["triggerPrice"] = None
        normalized["price"] = None
        normalized["timeInForce"] = "GTC"

    raw_cid = info[_ROW_CID]
    if isinstance(raw_cid, int) and not isinstance(raw_cid, bool):
        normalized["clientOrderId"] = str(raw_cid)
    elif isinstance(raw_cid, str) and raw_cid.strip().isdigit():
        normalized["clientOrderId"] = raw_cid.strip()
    elif raw_cid is None:
        normalized["clientOrderId"] = None
    return normalized


def _cid_matches(entry: Mapping[str, object], venue_id: str) -> bool:
    """Whether *entry*'s echoed ``cid`` equals the venue decimal *venue_id*."""
    echoed = entry_client_order_id(entry, exchange_id="bitfinex")
    if not isinstance(echoed, str) or not echoed.strip():
        return False
    return echoed.strip() == venue_id.strip()


def _row_timestamp(entry: Mapping[str, object]) -> int:
    """Return the row's update timestamp for newest-first history picks."""
    info = entry.get("info")
    if isinstance(info, list) and len(info) > _ROW_MTS_UPDATE:
        value = info[_ROW_MTS_UPDATE]
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return int(value)
    timestamp = entry.get("lastUpdateTimestamp") or entry.get("timestamp")
    if isinstance(timestamp, (int, float)) and not isinstance(timestamp, bool):
        return int(timestamp)
    return 0


def _abs_amount(value: object) -> Decimal:
    """Return the absolute value of a signed venue amount field."""
    if value is None:
        return Decimal(0)
    try:
        parsed = as_decimal(value, field="amount")
    except ValueError:
        return Decimal(0)
    return abs(parsed)


def _rebalance_used(entry: Mapping[str, object]) -> Mapping[str, object]:
    """Return *entry* with ``used`` rebuilt as ``total - free`` per currency.

    Bitfinex wallet rows carry the wallet balance (``total``) and the
    available balance (``free``) but never ``used``, so locked margin would
    read as unallocated. Applies to both the REST ``fetch_balance`` response
    and the resolved stream balance dict, which share the unified shape.
    """
    free = entry.get("free")
    total = entry.get("total")
    used = entry.get("used")
    if not isinstance(free, Mapping) or not isinstance(total, Mapping):
        return entry
    recomputed: dict[str, object] = {}
    for code in set(free) | set(total):
        free_value = free.get(code)
        total_value = total.get(code)
        if free_value is None or total_value is None:
            continue
        try:
            locked = as_decimal(total_value, field="total") - as_decimal(free_value, field="free")
        except ValueError:
            continue
        recomputed[str(code)] = str(max(locked, Decimal(0)))
    if not recomputed:
        return entry
    merged: dict[str, object] = dict(used) if isinstance(used, Mapping) else {}
    merged.update(recomputed)
    normalized = dict(entry)
    normalized["used"] = merged
    return normalized


def _drop_unknown_free(entry: Mapping[str, object]) -> Mapping[str, object]:
    """Drop currencies whose ``free`` the venue did not report.

    The ``ws`` snapshot and merged ``wu`` resolutions carry ``free=None``
    for currencies without a computed available balance; ``parse_balances``
    would reject the whole entry over one of them. A currency absent from
    the snapshot is simply not reported, so unknown rows are removed per
    currency instead.
    """
    free = entry.get("free")
    used = entry.get("used")
    total = entry.get("total")
    if not isinstance(free, Mapping) or not isinstance(total, Mapping):
        return entry
    known = {
        str(code)
        for code in set(free) | set(used if isinstance(used, Mapping) else ()) | set(total)
        if free.get(code) is not None
    }
    all_codes = {str(code) for code in set(free) | set(total)}
    if known == all_codes:
        return entry
    normalized = dict(entry)
    for key in ("free", "used", "total"):
        value = entry.get(key)
        if isinstance(value, Mapping):
            normalized[key] = {code: amount for code, amount in value.items() if str(code) in known}
    return normalized
