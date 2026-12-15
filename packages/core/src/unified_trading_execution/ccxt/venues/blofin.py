"""BloFin linear swap behavior.

BloFin keeps three order spaces behind one ``clientOrderId`` echo: regular
orders (``orderId``, ``orders-pending``/``orders-history``), algo trigger
orders (``algoId``, ``orders-algo-pending``/``orders-algo-history``, reached
through ``params.triggerPrice`` or the ``stopLossPrice``/``takeProfitPrice``
aliases), and TPSL protection orders (``tpslId``, ``orders-tpsl-*``). Algo
orders have no detail endpoint — every read is a listing scan — and CCXT's
``fetch_closed_orders`` ``trigger`` flag routes to the TPSL history rather
than the algo history, so the algo history is read through the implicit
``trade/orders-algo-history`` endpoint directly.

Positions report a real ``positionId`` plus ``createTime``/``updateTime`` in
``info``; the unified ``id`` is ``None`` and ``timestamp`` tracks
``updateTime``, so identity is applied from the raw row. The positions
channel pushes full rows and mark ticks but an empty ``data`` frame on close
never resolves a ``watch_positions`` call, so positions stay REST
authoritative. There is no private trade channel, so fills reconcile through
the REST fills ledger joined by venue order id.

Position protection is two owned reduce only market on trigger algo legs
placed through ``stopLossPrice``/``takeProfitPrice`` with deterministic
``ute<hash>`` client ids; the venue reports both legs identically, so the id
mask is the only side evidence.

Verified on the demo environment; see ``not_push/ccxt/BLOFIN_FINDINGS.md``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from unified_trading_execution.adapter import (
    Adapter,
    PositionProtectionCapability,
)
from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import (
    entry_client_order_id,
    from_blofin_client_order_id,
    is_same_client_order_id,
    to_blofin_client_order_id,
)
from unified_trading_execution.ccxt.positions import parse_position
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    blofin_is_protection_id,
    blofin_protection_client_order_ids,
    blofin_trigger_price_type,
    is_blofin_protection_entry,
    parse_blofin_protection_entry,
)
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    MAX_PAGES,
    order_id_client_map,
    to_platform_order_snapshot,
    trade_client_order_id,
    trade_order_id,
    translate_open_order,
)
from unified_trading_execution.ccxt.streams import order_from_stream
from unified_trading_execution.ccxt.venues.base import (
    CLOSED_LOOKUP_MARGIN_MS,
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
    OrderStatus,
    OrderType,
    TimeInForce,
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
)
from unified_trading_execution.types.position import Position

logger = logging.getLogger(__name__)

_OPEN_PAGE_LIMIT = 100
_FILL_PAGE_LIMIT = 100
_ALGO_HISTORY_PAGE_LIMIT = 100
_CANCEL_READBACK_ATTEMPTS = 4
_CANCEL_READBACK_DELAY_S = 1.0

# Raw ``orderType`` values that place an entry outside the regular order
# space. ``trigger`` is the algo space; TPSL rows carry stop or take profit
# trigger prices instead and are never user orders.
_ALGO_ORDER_TYPE = "trigger"


class BlofinLinearSwapBehavior(VenueBehavior):
    """BloFin USDT-margined perpetual swaps (demo environment only today)."""

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        return to_blofin_client_order_id(client_order_id)

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def apply_environment(self, client: Any) -> None:
        """Select the BloFin demo environment through sandbox mode.

        BloFin's only non-live endpoint set is the demo host
        (``demo-trading-openapi``), reached with ``set_sandbox_mode`` for
        both the DEMO and SANDBOX profile environments; the test URL set
        carries the REST and WS hosts together.
        """
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment not in (CcxtEnvironment.DEMO, CcxtEnvironment.SANDBOX):
            raise PlatformConnectionError(
                f"BloFin provides only a demo environment, not {environment.value}"
            )
        client.set_sandbox_mode(True)

    def supports_fill_stream(self) -> bool:
        """BloFin has no private trade channel; fills are REST reconciled."""
        return False

    def supports_position_stream(self) -> bool:
        """The positions channel never resolves a close frame.

        ``data: []`` pushes on close carry no rows, so ``watch_positions``
        only wakes on rows — a flat book would never report the close.
        REST ``fetch_positions`` stays authoritative.
        """
        return False

    def order_stream_watches(
        self, client: Any
    ) -> tuple[tuple[str, Callable[[], Awaitable[Any]]], ...]:
        """Subscribe the algo order channel next to the regular orders channel."""
        return (
            (
                "orders_algo",
                lambda: client.watch_orders(None, None, None, {"trigger": True}),
            ),
        )

    # ------------------------------------------------------------------
    # Translation
    # ------------------------------------------------------------------

    def translate_open_entry(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one REST open order, skipping owned protection legs."""
        if self._skip_entry(entry):
            return None
        order = translate_open_order(
            self._order_entry(entry),
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="blofin",
        )
        return self._normalize_trigger_record(order, entry)

    def translate_stream_order(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one streamed order with the REST translator."""
        if self._skip_entry(entry):
            return None
        order = order_from_stream(
            self._order_entry(entry),
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="blofin",
        )
        return self._normalize_trigger_record(order, entry)

    def _skip_entry(self, entry: Mapping[str, object]) -> bool:
        """Whether *entry* is venue protection rather than a user order.

        Owned legs are recognized by their ``ute<hash>`` client id, and
        standalone TPSL space orders are venue protection surfaces. A regular
        order carrying attached stop or take profit triggers is still a user
        order; its attachment fields are sanitized in ``_order_entry``.
        """
        if blofin_is_protection_id(entry_client_order_id(entry, exchange_id="blofin")):
            return True
        return _entry_space(entry) == "tpsl"

    @staticmethod
    def _order_entry(entry: Mapping[str, object]) -> Mapping[str, object]:
        """Return *entry* patched into a shape the shared translator reads.

        Algo rows report ``orderType=trigger`` which the unified type field
        keeps verbatim, and the execution price lives in ``orderPrice``
        (``-1`` for market). The patch restores ``market``/``limit`` and the
        trigger price so a resting algo order translates as a stop order.
        A regular order carrying attached TP/SL triggers keeps its user order
        shape with the attachment fields cleared.
        """
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return entry
        if info.get("orderType") == _ALGO_ORDER_TYPE:
            patched = dict(entry)
            price = entry.get("price")
            patched["type"] = "limit" if price not in (None, "") else "market"
            trigger_price = entry.get("triggerPrice")
            if trigger_price in (None, ""):
                raw_trigger = info.get("triggerPrice")
                if raw_trigger not in (None, ""):
                    patched["triggerPrice"] = raw_trigger
            return patched
        if _has_tpsl_triggers(info):
            patched = dict(entry)
            patched["takeProfitPrice"] = None
            patched["stopLossPrice"] = None
            return patched
        return entry

    @staticmethod
    def _normalize_trigger_record(
        order: OrderRecord | None, entry: Mapping[str, object]
    ) -> OrderRecord | None:
        """Report GTC for trigger orders resting until they fire."""
        if (
            order is not None
            and BlofinLinearSwapBehavior._entry_is_algo(entry)
            and order.time_in_force is not TimeInForce.GTC
        ):
            return replace(order, time_in_force=TimeInForce.GTC)
        return order

    @staticmethod
    def _entry_is_algo(entry: Mapping[str, object]) -> bool:
        info = entry.get("info")
        return isinstance(info, Mapping) and info.get("orderType") == _ALGO_ORDER_TYPE

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry lives in the algo trigger space."""
        return self._entry_is_algo(entry)

    def translate_stream_position(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> Position:
        """Positions stay REST authoritative; the stream hook is unused."""
        return parse_position(entry, instrument=instrument, fallback_time=fallback_time)

    def translate_stream_fill(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        client_order_id: str,
    ) -> FillRecord:
        """Fills are REST reconciled; the stream hook is unused."""
        return super().translate_stream_fill(
            entry, instrument=instrument, client_order_id=client_order_id
        )

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Return *position* with the venue ``positionId`` and open time.

        CCXT leaves the unified ``id`` empty and maps ``timestamp`` to
        ``updateTime``, which drifts on every mark tick; the raw row carries
        the stable ``positionId`` and the real ``createTime``.
        """
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return position
        updates: dict[str, Any] = {}
        position_id = info.get("positionId")
        if position.position_id is None and position_id not in (None, ""):
            updates["position_id"] = str(position_id)
        opened_at = _ms_datetime(info.get("createTime"))
        if position.opened_at is None and opened_at is not None:
            updates["opened_at"] = opened_at
        if not updates:
            return position
        return replace(position, **updates)

    # ------------------------------------------------------------------
    # Balance normalization
    # ------------------------------------------------------------------

    def normalize_balance_response(self, response: Mapping[str, object]) -> Mapping[str, object]:
        """Rebuild free/used/total from the raw account detail rows.

        CCXT reports ``total=equity`` which carries unrealized PnL, so the
        unified maps cannot satisfy ``free + used == total`` on a margin
        basis. The maps are rebuilt as ``free=available`` and
        ``used=frozen`` (position margin plus open order locks), which sums
        to the wallet ``balance`` exactly.
        """
        maps = _balance_maps_from_details(_balance_details(response.get("info")))
        if maps is None:
            return response
        normalized = dict(response)
        normalized["free"], normalized["used"], normalized["total"] = maps
        return normalized

    def normalize_balance_entry(self, entry: Mapping[str, object]) -> Mapping[str, object]:
        """Normalize one streamed ``account`` push into balance maps.

        The push carries the same ``details`` rows as REST under
        ``info.data``; only the currencies present are emitted.
        """
        maps = _balance_maps_from_details(_balance_details(entry.get("info")))
        if maps is None:
            return {"free": {}, "used": {}, "total": {}}
        free, used, total = maps
        return {"free": free, "used": used, "total": total}

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        adapter = self._adapter
        venue_id = to_blofin_client_order_id(client_order_id)
        hint = adapter._order_hints.get(client_order_id)
        entry = await self._find_entry(
            client,
            client_order_id,
            venue_id,
            hint=hint,
            platform_id=adapter._order_refs.get(client_order_id),
        )
        if entry is None:
            raise OrderNotFoundError(client_order_id)
        current = self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )
        if current.status is OrderStatus.CANCELLED:
            return current
        symbol = entry.get("symbol")
        order_id = entry.get("id")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("BloFin order lookup returned no symbol")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("BloFin order lookup returned no order id")
        space = _entry_space(entry)
        params: dict[str, object] = {}
        if space == "algo":
            params["trigger"] = True
        elif space == "tpsl":
            params["tpsl"] = True
        await adapter._call(
            "cancel_order",
            lambda: client.cancel_order(order_id, symbol, params),
        )
        # Cancelled orders stay visible in the listings, so the client id
        # refs are kept. Algo orders have no detail endpoint, so the
        # read back is a listing scan in every space.
        result = None
        for attempt in range(_CANCEL_READBACK_ATTEMPTS):
            if attempt:
                await asyncio.sleep(_CANCEL_READBACK_DELAY_S)
            result = await self._read_back(
                client,
                client_order_id=client_order_id,
                venue_id=venue_id,
                hint=hint,
                space=space,
                order_id=order_id,
                symbol=symbol,
            )
            if result is not None:
                break
        if result is None:
            entry = await self._find_entry(
                client,
                client_order_id,
                venue_id,
                hint=hint,
            )
            if entry is not None:
                result = self.parse_order_result(
                    entry,
                    client_order_id=client_order_id,
                    fallback_time=datetime.now(UTC),
                )
        if result is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        return result

    async def _read_back(
        self,
        client: Any,
        *,
        client_order_id: str,
        venue_id: str,
        hint: OrderHint | None,
        space: str,
        order_id: str,
        symbol: str,
    ) -> OrderResult | None:
        """Read one cancelled order back through its space's own surface."""
        adapter = self._adapter
        if space == "algo":
            entry = await self._find_entry(
                client,
                client_order_id,
                venue_id,
                hint=hint,
                algo_only=True,
            )
        elif space == "regular":
            try:
                response = await adapter._call(
                    "fetch_order",
                    lambda: client.fetch_order(order_id, symbol),
                )
            except OrderNotFoundError:
                return None
            if not isinstance(response, Mapping):
                raise PlatformError("CCXT fetch_order did not return an order mapping")
            echoed = entry_client_order_id(response, exchange_id="blofin")
            if echoed is not None and not is_same_client_order_id(
                echoed, venue_id, exchange_id="blofin"
            ):
                return None
            return self.parse_order_result(
                response,
                client_order_id=client_order_id,
                fallback_time=datetime.now(UTC),
            )
        else:
            entry = await self._find_entry(
                client,
                client_order_id,
                venue_id,
                hint=hint,
                tpsl_only=True,
            )
        if entry is None:
            return None
        return self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_blofin_client_order_id(client_order_id)
        hint = adapter._order_hints.get(client_order_id)
        platform_id = adapter._order_refs.get(client_order_id)
        if hint is not None and platform_id and not hint.trigger:
            # The regular detail endpoint serves every lifecycle state;
            # algo orders have no detail endpoint and always list.
            try:
                response = await adapter._call(
                    "fetch_order",
                    lambda: client.fetch_order(platform_id, hint.symbol),
                )
            except OrderNotFoundError:
                response = None
            if isinstance(response, Mapping):
                echoed = entry_client_order_id(response, exchange_id="blofin")
                if echoed is None or is_same_client_order_id(
                    echoed, venue_id, exchange_id="blofin"
                ):
                    return self.parse_order_result(
                        response,
                        client_order_id=client_order_id,
                        fallback_time=datetime.now(UTC),
                    )
        entry = await self._find_entry(
            client,
            client_order_id,
            venue_id,
            hint=hint,
        )
        if entry is None:
            return None
        return self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through the BloFin order listings."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_blofin_client_order_id(context.client_order_id)
        hint = adapter._order_hints.get(context.client_order_id)
        if hint is None:
            hint = OrderHint(
                symbol=adapter._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        entry = await self._find_entry(
            client,
            context.client_order_id,
            venue_id,
            hint=hint,
            since=context.submitted_at,
        )
        if entry is not None:
            return adapter._resolution_for(entry, context.client_order_id)
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="BloFin open and history lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a snapshot only when the echoed client order id matches."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_blofin_client_order_id(context.client_order_id)
        hint = adapter._order_hints.get(context.client_order_id)
        if hint is None:
            hint = OrderHint(
                symbol=adapter._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        entry = await self._find_entry(
            client,
            context.client_order_id,
            venue_id,
            hint=hint,
            since=context.submitted_at,
        )
        if entry is None:
            return None
        echoed = entry_client_order_id(entry, exchange_id="blofin")
        if echoed is not None and not is_same_client_order_id(
            echoed, venue_id, exchange_id="blofin"
        ):
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id="blofin"
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return every open order across the regular and algo spaces.

        The TPSL space holds venue protection orders only, which are never
        user orders, so it is not listed here.
        """
        entries: list[Mapping[str, object]] = []
        entries.extend(await self._pending_entries(client, algo=False))
        entries.extend(await self._pending_entries(client, algo=True))
        return entries

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch fills from ``trade/fills-history`` and join them to orders.

        Fill rows carry ``orderId`` but no client order id, so the join is
        two hops: fill order id to the order listing (regular, algo, or a
        fired trigger's spawned order), then the listing's echoed
        ``clientOrderId`` to the core record.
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
        trades = await self._fetch_trade_rows(client, since_ms=since_ms)
        if not trades:
            return {}

        open_entries = await self.fetch_open_entries(client)
        id_map = {platform_id: cid for cid, platform_id in adapter._order_refs.items()}
        id_map.update(order_id_client_map(open_entries, exchange_id="blofin"))
        id_map.update(self._source_order_id_map(open_entries))
        unresolved = any(
            trade_client_order_id(trade, exchange_id="blofin") is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved:
            history_entries = await self._history_entries(client, since_ms=since_ms)
            id_map.update(order_id_client_map(history_entries, exchange_id="blofin"))
            id_map.update(self._source_order_id_map(history_entries))
        return adapter._translate_fills(client, trades, id_map)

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
        """Set or reprice protection on one BloFin net position.

        Owned protective algo orders are cancelled and confirmed gone
        before replacement. An unmentioned side keeps its price and trigger
        basis.
        """
        if not self._protection_profile(instrument):
            return await super().modify_position_tpsl(
                instrument,
                position_id,
                take_profit=take_profit,
                stop_loss=stop_loss,
                trigger_basis=trigger_basis,
            )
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
        current = self.read_protection(owned, parse_blofin_protection_entry)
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
        """Read protection from the owned algo legs for one position."""
        if not self._protection_profile(instrument):
            return await super().get_position_tpsl(instrument, position_id)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            return None
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        parsed = self.read_protection(owned, parse_blofin_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on one BloFin net position.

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
        current = self.read_protection(owned, parse_blofin_protection_entry)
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
    # Private lookups
    # ------------------------------------------------------------------

    def _history_since_ms(self, reference: datetime | None) -> int | None:
        if reference is None:
            return None
        return max(0, int(reference.timestamp() * 1000) - CLOSED_LOOKUP_MARGIN_MS)

    async def _pending_entries(
        self,
        client: Any,
        *,
        algo: bool,
        symbol: str | None = None,
    ) -> list[Mapping[str, object]]:
        """Read one pending order space; BloFin serves it unpaginated."""
        params: dict[str, object] = {"trigger": True} if algo else {}
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(symbol, None, _OPEN_PAGE_LIMIT, params),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT fetch_open_orders returned a non mapping entry")
            entries.append(entry)
        return entries

    async def _regular_history_entries(
        self,
        client: Any,
        *,
        symbol: str | None = None,
        since_ms: int | None = None,
    ) -> list[Mapping[str, object]]:
        """Read finished regular orders (``trade/orders-history``)."""
        response = await self._adapter._call(
            "fetch_closed_orders",
            lambda: client.fetch_closed_orders(symbol, since_ms, _OPEN_PAGE_LIMIT),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_closed_orders did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT fetch_closed_orders returned a non mapping entry")
            if since_ms is not None and not self._entry_is_recent(entry, since_ms):
                continue
            entries.append(entry)
        return entries

    async def _algo_history_entries(
        self,
        client: Any,
        *,
        symbol: str | None = None,
        since_ms: int | None = None,
    ) -> list[Mapping[str, object]]:
        """Read finished algo orders through the implicit history endpoint.

        CCXT's ``fetch_closed_orders`` ``trigger`` flag routes to the TPSL
        history, so the algo history is called directly and each raw row is
        parsed with the venue's own ``parse_order``.
        """
        adapter = self._adapter
        market_id = None
        if symbol is not None:
            markets = getattr(client, "markets", None)
            if isinstance(markets, Mapping):
                market = markets.get(symbol)
                if isinstance(market, Mapping):
                    market_id = market.get("id")
        params: dict[str, object] = {"limit": _ALGO_HISTORY_PAGE_LIMIT}
        # The algo listings reject a missing orderType (152001); ccxt's
        # unified fetch_open_orders sends ``trigger`` but fetch_closed_orders
        # routes that flag to the TPSL history, so the raw call pins it here.
        params["orderType"] = "trigger"
        if isinstance(market_id, str) and market_id.strip():
            params["instId"] = market_id
        if since_ms is not None:
            params["begin"] = since_ms

        async def fetch_history(p: dict[str, object] = params) -> Any:
            return await client.privateGetTradeOrdersAlgoHistory(p)

        response = await adapter._call("fetch_order_history", fetch_history)
        data = response.get("data") if isinstance(response, Mapping) else response
        if not isinstance(data, (list, tuple)):
            raise PlatformError("CCXT fetch_order_history did not return algo entries")
        parse = getattr(client, "parse_orders", None)
        if not callable(parse):
            raise PlatformError("CCXT client cannot parse algo order rows")
        entries: list[Mapping[str, object]] = []
        for entry in parse(list(data)):
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT fetch_order_history returned a non mapping entry")
            if since_ms is not None and not self._entry_is_recent(entry, since_ms):
                continue
            entries.append(entry)
        return entries

    async def _tpsl_entries(
        self,
        client: Any,
        *,
        symbol: str | None = None,
        since_ms: int | None = None,
    ) -> list[Mapping[str, object]]:
        """Read TPSL space entries for the rare client id that lands there."""
        entries: list[Mapping[str, object]] = []
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(symbol, None, _OPEN_PAGE_LIMIT, {"tpsl": True}),
        )
        if isinstance(response, (list, tuple)):
            entries.extend(entry for entry in response if isinstance(entry, Mapping))
        response = await self._adapter._call(
            "fetch_closed_orders",
            lambda: client.fetch_closed_orders(symbol, since_ms, _OPEN_PAGE_LIMIT, {"tpsl": True}),
        )
        if isinstance(response, (list, tuple)):
            entries.extend(
                entry
                for entry in response
                if isinstance(entry, Mapping)
                and (since_ms is None or self._entry_is_recent(entry, since_ms))
            )
        return entries

    async def _history_entries(
        self,
        client: Any,
        *,
        symbol: str | None = None,
        since_ms: int | None = None,
    ) -> list[Mapping[str, object]]:
        """Read finished orders across the regular, algo, and TPSL spaces."""
        entries = await self._regular_history_entries(client, symbol=symbol, since_ms=since_ms)
        entries.extend(await self._algo_history_entries(client, symbol=symbol, since_ms=since_ms))
        entries.extend(await self._tpsl_entries(client, symbol=symbol, since_ms=since_ms))
        return entries

    @staticmethod
    def _entry_is_recent(entry: Mapping[str, object], since_ms: int) -> bool:
        """Whether a history entry is inside the closed order window."""
        timestamp = entry.get("timestamp")
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
            return True
        return timestamp >= since_ms

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        venue_id: str,
        *,
        hint: OrderHint | None,
        platform_id: str | None = None,
        since: datetime | None = None,
        algo_only: bool = False,
        tpsl_only: bool = False,
    ) -> Mapping[str, object] | None:
        """Find one order by client id across the BloFin order spaces.

        Pending spaces are scanned first, then history; a trigger hint
        narrows the search to the algo space, while a missing hint scans
        every space so a restarted session still resolves the order.
        """
        symbol = hint.symbol if hint is not None else None
        since_ms = self._history_since_ms(since)
        search_algo = algo_only or (not tpsl_only and (hint is None or hint.trigger))
        search_regular = not algo_only and not tpsl_only and (hint is None or not hint.trigger)
        search_tpsl = tpsl_only or (hint is None and not algo_only)

        if platform_id is not None and hint is not None and not hint.trigger and not algo_only:
            direct = await self._fetch_regular_by_id(client, platform_id, hint.symbol)
            if direct is not None:
                return direct

        if search_algo:
            entries = await self._pending_entries(client, algo=True, symbol=symbol)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        if search_regular:
            entries = await self._pending_entries(client, algo=False, symbol=symbol)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        if search_tpsl:
            entries = await self._tpsl_entries(client, symbol=symbol, since_ms=since_ms)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match

        if search_regular:
            entries = await self._regular_history_entries(client, symbol=symbol, since_ms=since_ms)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        if search_algo:
            entries = await self._algo_history_entries(client, symbol=symbol, since_ms=since_ms)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        return None

    async def _fetch_regular_by_id(
        self,
        client: Any,
        platform_id: str,
        symbol: str | None,
    ) -> Mapping[str, object] | None:
        """Read one regular order through the detail endpoint, if it exists."""
        adapter = self._adapter
        if symbol is None:
            return None
        try:
            response = await adapter._call(
                "fetch_order",
                lambda: client.fetch_order(platform_id, symbol),
            )
        except OrderNotFoundError:
            return None
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT fetch_order did not return an order mapping")
        return response

    def _match_entry(
        self,
        entries: list[Mapping[str, object]],
        client_order_id: str,
        venue_id: str,
    ) -> Mapping[str, object] | None:
        adapter = self._adapter
        matches = [
            entry
            for entry in entries
            if is_same_client_order_id(
                entry_client_order_id(entry, exchange_id="blofin"),
                venue_id,
                exchange_id="blofin",
            )
        ]
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError("BloFin listing returned multiple orders for one client order id")
        match = matches[0]
        symbol = match.get("symbol")
        if isinstance(symbol, str) and symbol.strip():
            adapter._order_hints[client_order_id] = OrderHint(
                symbol=symbol, trigger=self.entry_is_trigger(match)
            )
        return match

    @staticmethod
    def _source_order_id_map(entries: list[Mapping[str, object]]) -> dict[str, str]:
        """Map venue order ids to the client id that owns them.

        A fired trigger settles under a spawned regular order whose
        ``clientOrderId`` is empty; the child row instead carries
        ``algoClientOrderId`` — the parent algo order's client id verbatim —
        plus an ``algoId`` backlink, so the child's own order id maps straight
        to the parent's client id. Attached protection legs name their parent
        through ``attachTpslId``/``attachAlgoId``/``sourceOrderId`` the same
        way. All of these join a fill back to the order that carried the
        client id.
        """
        mapping: dict[str, str] = {}
        for entry in entries:
            info = entry.get("info")
            client_id = entry_client_order_id(entry, exchange_id="blofin")
            if not isinstance(info, Mapping):
                continue
            order_id = entry.get("id")
            algo_client_id = info.get("algoClientOrderId")
            if (
                isinstance(order_id, str)
                and order_id.strip()
                and isinstance(algo_client_id, str)
                and algo_client_id.strip()
            ):
                mapping[order_id.strip()] = from_blofin_client_order_id(algo_client_id.strip())
            if not isinstance(client_id, str):
                continue
            for key in ("sourceOrderId", "attachTpslId", "attachAlgoId"):
                raw = info.get(key)
                if isinstance(raw, str) and raw.strip():
                    mapping[raw.strip()] = from_blofin_client_order_id(client_id)
        return mapping

    async def _fetch_trade_rows(
        self,
        client: Any,
        *,
        since_ms: int | None,
    ) -> list[Mapping[str, object]]:
        """Page the fills ledger into unified shaped trade entries.

        ``trade/fills-history`` is account wide; ``begin`` bounds the window
        and pages advance on the last row timestamp with trade id dedup, so
        same millisecond fills are not skipped.
        """
        adapter = self._adapter
        rows: list[Mapping[str, object]] = []
        seen: set[object] = set()
        cursor = since_ms

        for _ in range(MAX_PAGES):
            begin = cursor

            async def fetch_page(page_begin: int | None = begin) -> Any:
                return await client.fetch_my_trades(None, page_begin, _FILL_PAGE_LIMIT)

            response = await adapter._call("fetch_my_trades", fetch_page)
            if not isinstance(response, (list, tuple)):
                raise PlatformError("CCXT fetch_my_trades did not return a list")
            page = [entry for entry in response if isinstance(entry, Mapping)]
            added = 0
            last_timestamp: int | None = None
            for entry in page:
                identity = entry.get("id")
                key = identity if isinstance(identity, str) and identity else repr(entry)
                if key in seen:
                    continue
                seen.add(key)
                rows.append(entry)
                added += 1
                timestamp = entry.get("timestamp")
                ts: int | None = None
                if isinstance(timestamp, int) and not isinstance(timestamp, bool):
                    ts = timestamp
                elif isinstance(timestamp, float):
                    ts = int(timestamp)
                if ts is not None:
                    last_timestamp = ts if last_timestamp is None else max(last_timestamp, ts)
            if len(page) < _FILL_PAGE_LIMIT or added == 0:
                break
            if last_timestamp is None or (cursor is not None and last_timestamp <= cursor):
                break
            cursor = int(last_timestamp)
        return rows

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

        def fetch_positions() -> Any:
            return client.fetch_positions()

        page = await adapter._call("fetch_positions", fetch_positions)
        if not isinstance(page, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        matches: list[Mapping[str, object]] = []
        for entry in page:
            if not isinstance(entry, Mapping):
                continue
            if entry.get("symbol") != symbol:
                continue
            info = entry.get("info")
            raw_id = info.get("positionId") if isinstance(info, Mapping) else None
            entry_id = str(raw_id) if raw_id not in (None, "") else entry.get("id")
            if entry_id == position_id:
                matches.append(entry)
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"BloFin returned multiple positions for id {position_id!r} on {symbol}"
            )
        return matches[0]

    async def _protection_entries(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> list[Mapping[str, object]]:
        """Return the adapter's pending protective algo orders for one position."""
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(symbol, None, None, {"trigger": True}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        return [
            entry
            for entry in response
            if isinstance(entry, Mapping)
            and entry.get("symbol") == symbol
            and is_blofin_protection_entry(entry, position_id=position_id)
        ]

    async def _cancel_protection_entries(
        self,
        client: Any,
        entries: list[Mapping[str, object]],
    ) -> None:
        """Cancel owned protective algo orders through the algo cancel route."""
        adapter = self._adapter
        for entry in entries:
            order_id = entry.get("id")
            symbol = entry.get("symbol")
            if not isinstance(order_id, str) or not order_id.strip():
                raise PlatformError("BloFin protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("BloFin protective order has no symbol")

            async def cancel_one(
                venue_id: str = order_id,
                market_symbol: str = symbol,
            ) -> Any:
                return await client.cancel_order(venue_id, market_symbol, {"trigger": True})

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
        """Place the owned protective algo orders for one position.

        Each leg is a reduce only market on trigger order; the venue routes
        the ``stopLossPrice``/``takeProfitPrice`` params to the algo endpoint
        with ``reduceOnly`` implied, and ``triggerPriceType`` carries the
        trigger basis.
        """
        if take_profit_price is None and stop_loss_price is None:
            return
        if quantity == 0:
            raise PlatformError("a protective order needs a non zero position quantity")
        adapter = self._adapter
        amount = adapter._format_amount(client, symbol, abs(quantity))
        side = "sell" if quantity > 0 else "buy"
        take_profit_id, stop_loss_id = blofin_protection_client_order_ids(
            position_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_type=_basis_text(take_profit_basis),
            stop_loss_type=_basis_text(stop_loss_basis),
        )
        legs = (
            ("takeProfitPrice", take_profit_price, take_profit_id, take_profit_basis),
            ("stopLossPrice", stop_loss_price, stop_loss_id, stop_loss_basis),
        )
        for alias, leg_price, leg_id, leg_basis in legs:
            if leg_price is None or leg_id is None:
                continue
            params: dict[str, object] = {
                "clientOrderId": leg_id,
                alias: leg_price,
                "reduceOnly": True,
            }
            price_type = blofin_trigger_price_type(leg_basis)
            if price_type is not None:
                params["triggerPriceType"] = price_type

            async def place(
                p: dict[str, object] = params,
            ) -> Any:
                return await client.create_order(symbol, "market", side, amount, None, p)

            response = await adapter._call("place_order", place)
            if not isinstance(response, Mapping) or not response.get("id"):
                raise PlatformError("CCXT create_order response placed no protective order")


def _entry_space(entry: Mapping[str, object]) -> str:
    """Return the order space an entry lives in: ``algo``, ``tpsl``, or ``regular``.

    Algo rows carry ``algoId`` and report ``orderType=trigger``; the venue
    also echoes a ``tpslId`` field on algo rows, so the algo check must run
    first. TPSL space rows carry ``tpslId`` with stop or take profit trigger
    prices and no order or algo id.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return "regular"
    if info.get("orderType") == _ALGO_ORDER_TYPE or info.get("algoId") not in (None, ""):
        return "algo"
    if _has_tpsl_triggers(info) and info.get("tpslId") not in (None, ""):
        return "tpsl"
    return "regular"


def _has_tpsl_triggers(info: Mapping[str, object]) -> bool:
    """Whether a raw row carries attached or standalone TP/SL trigger prices."""
    for key in ("slTriggerPrice", "tpTriggerPrice"):
        value = info.get(key)
        if value not in (None, ""):
            return True
    return False


def _balance_details(info: object) -> list[Mapping[str, object]]:
    """Return the account ``details`` rows from a REST or stream balance payload."""
    if not isinstance(info, Mapping):
        return []
    data = info.get("data")
    if not isinstance(data, Mapping):
        return []
    details = data.get("details")
    if not isinstance(details, (list, tuple)):
        return []
    return [row for row in details if isinstance(row, Mapping)]


def _balance_maps_from_details(
    details: list[Mapping[str, object]],
) -> tuple[dict[str, object], dict[str, object], dict[str, object]] | None:
    """Build ``free``/``used``/``total`` maps on a margin basis.

    ``available`` is what the account can still commit and ``frozen`` is the
    margin plus order locks the venue holds back; their sum is the wallet
    ``balance``. Rows without a usable ``available`` are skipped.
    """
    if not details:
        return None
    free: dict[str, object] = {}
    used: dict[str, object] = {}
    total: dict[str, object] = {}
    for row in details:
        currency = row.get("currency")
        if not isinstance(currency, str) or not currency.strip():
            continue
        available = _decimal_or_none(row.get("available"))
        if available is None:
            available = _decimal_or_none(row.get("availableEquity"))
        if available is None:
            continue
        frozen = _decimal_or_none(row.get("frozen"))
        locked = frozen if frozen is not None and frozen > 0 else Decimal("0")
        key = currency.strip()
        free[key] = format(available, "f")
        used[key] = format(locked, "f")
        total[key] = format(available + locked, "f")
    if not total:
        return None
    return free, used, total


def _decimal_or_none(value: object) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        return as_decimal(value, field="balance")
    except ValueError:
        return None


def _ms_datetime(value: object) -> datetime | None:
    """Return a millisecond timestamp as a UTC datetime, or ``None``."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    if not isinstance(value, (int, float, str)):
        return None
    try:
        milliseconds = int(value)
    except (TypeError, ValueError):
        return None
    if milliseconds <= 0:
        return None
    try:
        return datetime.fromtimestamp(milliseconds / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def _basis_text(basis: TrailingBasis | None) -> str | None:
    """Return the basis text hashed into a protection id."""
    if basis is None:
        return None
    return blofin_trigger_price_type(basis)
