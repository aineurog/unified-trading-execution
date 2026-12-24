"""WOOFi Pro venue behavior — Orderly Network EVM perpetual swaps.

Verified against the Orderly testnet (``testnet-api-evm.orderly.org``) on
2026-12-18; raw payloads and the full contract live in
``not_push/ccxt/WOOFI_FINDINGS.md``.

Order spaces: regular orders (``POST /v1/order``) and algo orders
(``POST /v1/algo/order``). CCXT routes trigger orders to the algo endpoint
when ``triggerPrice``/``stopLoss``/``takeProfit``/``childOrders`` params are
present, so trigger entries ride the normal ``create_order`` path with a
``triggerPrice`` param. Algo rows never appear in the regular order
listings; they are read through ``algo/orders``,
``algo/order/{algo_order_id}``, and ``algo/client/order/{client_order_id}``.

Position protection is venue native: one ``POSITIONAL_TP_SL`` algo order per
position carries ``CLOSE_POSITION`` take profit and stop loss legs. There are
no owned ``ute<hash>`` legs — the venue scopes the structure to the position
and enforces one untriggered positional TP/SL per symbol per side.

Positions carry no venue id; the leg id is synthesized as
``<symbol>:<timestamp>`` from the signed ``position_qty`` row's stable
position-event timestamp, which changes on every open and direction flip.

The private balance channel exists but does not push on order flow, so REST
``fetch_balance`` stays authoritative. Algo lifecycle pushes ride the
``algoexecutionreport`` private topic next to ``executionreport``.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

from unified_trading_execution.adapter import Adapter, PositionProtectionCapability
from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import (
    CcxtOrderRequest,
    from_woofipro_client_order_id,
    parse_order_result,
    to_woofipro_client_order_id,
)
from unified_trading_execution.ccxt.positions import parse_position
from unified_trading_execution.ccxt.profiles import CcxtEnvironment
from unified_trading_execution.ccxt.protection import ParsedProtection
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    MAX_PAGES,
    PAGE_SIZE,
    fetch_pages,
    order_id_client_map,
    to_platform_order_snapshot,
    trade_client_order_id,
    trade_order_id,
    translate_open_order,
)
from unified_trading_execution.ccxt.streams import order_from_stream
from unified_trading_execution.ccxt.venues.base import (
    VenueBehavior,
    signed_position_quantity,
)
from unified_trading_execution.errors import (
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
)
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.enums import AssetClass, OrderType
from unified_trading_execution.types.instrument import Instrument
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
from unified_trading_execution.types.position import Position

logger = logging.getLogger(__name__)

_EXCHANGE_ID = "woofipro"

# Algo root types that are position protection structures rather than user
# orders. ``TP_SL`` and ``POSITIONAL_TP_SL`` roots are skipped from order
# listings; their child legs always carry a nonzero ``parent_algo_order_id``
# and are skipped unconditionally. User trigger orders store as
# ``TAKE_PROFIT``/``STOP_LOSS``/``TRAILING_STOP``/``BRACKET`` roots and stay.
_PROTECTION_ALGO_TYPES = frozenset({"TP_SL", "POSITIONAL_TP_SL"})
_ACTIVE_ALGO_STATUSES = frozenset({"NEW", "TRIGGERED", "CANCEL_SENT"})


def _venue_symbol(client: Any, symbol: str) -> str:
    """Return the Orderly market id (``PERP_BTC_USDC``) for a unified symbol."""
    market = client.market(symbol)
    venue_id = market.get("id") if isinstance(market, Mapping) else None
    if not isinstance(venue_id, str) or not venue_id:
        raise PlatformError(f"WOOFi Pro market {symbol!r} has no venue id")
    return venue_id


def _algo_entries(data: object) -> list[Mapping[str, object]]:
    """Flatten an ``algo/orders`` response into row mappings."""
    if not isinstance(data, Mapping):
        return []
    payload = data.get("data")
    rows = payload.get("rows") if isinstance(payload, Mapping) else payload
    if not isinstance(rows, list):
        return []
    return [row for row in rows if isinstance(row, Mapping)]


def _child_orders(row: Mapping[str, object]) -> list[Mapping[str, object]]:
    children = row.get("child_orders")
    if not isinstance(children, list):
        return []
    return [child for child in children if isinstance(child, Mapping)]


class WoofiProLinearSwapBehavior(VenueBehavior):
    """WOOFi Pro USDC-margined linear perpetual swaps (Orderly testnet)."""

    # ------------------------------------------------------------------
    # Client order id shape
    # ------------------------------------------------------------------

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        return to_woofipro_client_order_id(client_order_id)

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def client_parameters(self, parameters: dict[str, Any]) -> None:
        """Forward the Orderly account id next to the key pair.

        ccxt woofipro requires ``accountId`` for the ``orderly-account-id``
        header on every private call; the adapter carries it on
        ``CcxtConfig.account_id``. Public only configs pass through.
        """
        account_id = self._adapter._config.account_id
        if account_id:
            parameters["accountId"] = account_id

    def apply_environment(self, client: Any) -> None:
        """Select the Orderly testnet through sandbox mode.

        The venue's only non-live endpoint set is the Orderly testnet
        (``testnet-api-evm.orderly.org``), reached with
        ``set_sandbox_mode(True)``; there is no demo-trading flag.
        """
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment is not CcxtEnvironment.SANDBOX:
            raise PlatformConnectionError(
                f"WOOFi Pro provides only a testnet environment, not {environment.value}"
            )
        client.set_sandbox_mode(True)

    def declared_order_types(self) -> frozenset[OrderType]:
        return frozenset(
            {
                OrderType.MARKET,
                OrderType.LIMIT,
                OrderType.STOP,
                OrderType.STOP_LIMIT,
            }
        )

    def supports_balance_stream(self) -> bool:
        """The balance channel never pushed during verified order flow."""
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
    # Order request build
    # ------------------------------------------------------------------

    def build_order_request(
        self,
        order: UnifiedOrder,
        *,
        symbol: str,
        amount: str,
        price: str | None,
        stop_price: str | None,
    ) -> CcxtOrderRequest:
        """Translate a validated order into the venue request shape.

        Stop orders carry ``triggerPrice`` so CCXT routes them to
        ``POST /v1/algo/order`` as ``algo_type: STOP``; the venue derives the
        stored TP/SL label from direction, so intent lives in the trigger
        price, side, and reduce-only flag — never in ``algo_type``.
        """
        order_type = order.order_type
        is_stop = order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
        params: dict[str, object] = {}
        if order.client_order_id is not None:
            params["clientOrderId"] = self.to_venue_client_order_id(order.client_order_id)
        if order.reduce_only:
            params["reduceOnly"] = True
        if is_stop:
            if stop_price is None:
                raise PlatformError("stop order reached request build without a stop price")
            params["triggerPrice"] = stop_price
        ccxt_type = "limit" if order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) else "market"
        return CcxtOrderRequest(
            symbol=symbol,
            order_type=ccxt_type,
            side=order.side.value.lower(),
            amount=amount,
            price=price if ccxt_type == "limit" else None,
            params=params,
        )

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry is an algo trigger order, not a plain order."""
        info = entry.get("info")
        if isinstance(info, Mapping) and (
            info.get("algo_type") is not None or info.get("algoType") is not None
        ):
            return True
        return entry.get("triggerPrice") is not None or entry.get("trigger_price") is not None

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
        """Translate one REST open order, skipping protection structures."""
        normalized = self._normalize_entry(entry, instrument=instrument)
        if normalized is None:
            return None
        return translate_open_order(
            normalized,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id=_EXCHANGE_ID,
        )

    def translate_stream_order(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one streamed order, including algo channel rows."""
        normalized = self._normalize_entry(entry, instrument=instrument)
        if normalized is None:
            return None
        return order_from_stream(
            normalized,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id=_EXCHANGE_ID,
        )

    def _normalize_entry(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument | None = None,
    ) -> Mapping[str, object] | None:
        """Return a CCXT-order-shaped mapping, or ``None`` to skip the row.

        Raw algo rows (from ``algo/orders`` or the ``algoexecutionreport``
        stream) are reshaped into the unified order envelope; regular CCXT
        order rows pass through untouched.
        """
        info = entry.get("info")
        raw = info if isinstance(info, Mapping) else entry
        algo_type = raw.get("algo_type") or raw.get("algoType")
        if algo_type is None and "algo_order_id" not in raw and "algoOrderId" not in raw:
            return entry
        # Algo row: children and protection roots are not user orders.
        parent = raw.get("parent_algo_order_id") or raw.get("parentAlgoOrderId") or 0
        try:
            parent_id = int(str(parent))
        except (TypeError, ValueError):
            parent_id = 0
        if parent_id != 0:
            return None
        if isinstance(algo_type, str) and algo_type in _PROTECTION_ALGO_TYPES:
            return None
        status = str(raw.get("algo_status") or raw.get("algoStatus") or raw.get("status") or "")
        unified_status = {
            "NEW": "open",
            "TRIGGERED": "open",
            "CANCEL_SENT": "open",
            "FILLED": "closed",
            "CANCELLED": "canceled",
            "FAIL": "canceled",
            "FAIL_TRIGGER": "canceled",
            "FAIL_EXECUTE": "canceled",
        }.get(status.upper(), "open")
        venue_symbol = raw.get("symbol")
        unified_symbol = self._unified_symbol(str(venue_symbol)) if venue_symbol else None
        if unified_symbol is None:
            return None
        type_raw = str(raw.get("type") or raw.get("order_type") or "").lower()
        order_type = {
            "limit": "limit",
            "limit_order": "limit",
            "market": "market",
            "market_order": "market",
        }.get(type_raw, type_raw or "market")
        amount = raw.get("quantity") or raw.get("order_quantity") or raw.get("orderQuantity")
        trigger = raw.get("trigger_price")
        if trigger is None:
            trigger = raw.get("triggerPrice")
        price = raw.get("price", raw.get("order_price"))
        created = raw.get("created_time") or raw.get("createdTime") or raw.get("timestamp")
        updated = raw.get("updated_time") or raw.get("updatedTime")
        client_id = raw.get("client_order_id") or raw.get("clientOrderId")
        algo_id = (
            raw.get("algo_order_id")
            or raw.get("algoOrderId")
            or raw.get("order_id")
            or raw.get("orderId")
        )
        filled = raw.get("total_executed_quantity") or raw.get("totalExecutedQuantity")
        average = (
            raw.get("average_executed_price")
            or raw.get("avgPrice")
            or raw.get("averageExecutedPrice")
        )
        reduce_only = raw.get("reduce_only")
        if reduce_only is None:
            reduce_only = raw.get("reduceOnly")
        normalized: dict[str, object] = {
            "id": str(algo_id) if algo_id not in (None, "") else None,
            "clientOrderId": (
                from_woofipro_client_order_id(str(client_id))
                if isinstance(client_id, str) and client_id.strip()
                else None
            ),
            "symbol": unified_symbol,
            "type": order_type,
            "side": str(raw.get("side") or "").lower(),
            "amount": amount,
            "price": price if order_type == "limit" else None,
            "average": average,
            "triggerPrice": trigger,
            "status": unified_status,
            "timestamp": created,
            "lastUpdateTimestamp": updated,
            "reduceOnly": reduce_only,
            "info": dict(raw),
        }
        if filled is not None:
            normalized["filled"] = filled
        return normalized

    def _unified_symbol(self, venue_id: str) -> str | None:
        """Return the unified symbol for an Orderly market id."""
        try:
            client = self._adapter._require_client()
        except Exception:
            return None
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            return None
        for market in markets.values():
            if isinstance(market, Mapping) and market.get("id") == venue_id:
                symbol = market.get("symbol")
                return symbol if isinstance(symbol, str) else None
        return None

    def translate_stream_position(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> Position:
        """Translate one streamed position leg with the synthesized id.

        The private position channel pushes full rows carrying the same
        stable position-event ``timestamp`` as REST, so the synthesized
        ``<symbol>:<timestamp>`` id matches the REST snapshot identity.
        """
        position = parse_position(entry, instrument=instrument, fallback_time=fallback_time)
        return self.apply_position_identity(position, entry)

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Assign the synthesized ``<symbol>:<timestamp>`` leg id."""
        if position.position_id is not None:
            return position
        info = entry.get("info")
        raw = info if isinstance(info, Mapping) else entry
        timestamp = raw.get("timestamp") or raw.get("updated_time") or entry.get("timestamp")
        symbol = raw.get("symbol") or entry.get("symbol") or ""
        if timestamp in (None, "", 0):
            return position
        position_id = f"{symbol}:{timestamp}"
        opened_at = position.opened_at
        if opened_at is None:
            try:
                opened_at = datetime.fromtimestamp(int(str(timestamp)) / 1000, tz=UTC)
            except (TypeError, ValueError, OSError):
                opened_at = None
        return replace(position, position_id=position_id, opened_at=opened_at)

    # ------------------------------------------------------------------
    # Order lookups and cancel
    # ------------------------------------------------------------------

    async def _algo_row_by_client_id(
        self, client: Any, venue_client_id: str
    ) -> Mapping[str, object] | None:
        """Return the algo row for a client order id, or ``None``."""
        adapter = self._adapter
        try:
            response = await adapter._call(
                "fetch2",
                lambda: client.fetch2(
                    f"algo/client/order/{venue_client_id}", ["v1", "private"], "GET"
                ),
            )
        except Exception as exc:
            text = str(exc)
            if "not exists" in text or "-1006" in text:
                return None
            raise
        if not isinstance(response, Mapping):
            return None
        data = response.get("data")
        return data if isinstance(data, Mapping) else None

    async def _algo_row_by_id(
        self, client: Any, algo_order_id: object
    ) -> Mapping[str, object] | None:
        if algo_order_id in (None, ""):
            return None
        response = await self._adapter._call(
            "fetch2",
            lambda: client.fetch2(f"algo/order/{algo_order_id}", ["v1", "private"], "GET"),
        )
        if not isinstance(response, Mapping):
            return None
        data = response.get("data")
        return data if isinstance(data, Mapping) else None

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        """Return one order by client id across regular and algo spaces."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = self.to_venue_client_order_id(client_order_id)
        hint = adapter._order_hints.get(client_order_id)
        if hint is not None and hint.trigger:
            row = await self._algo_row_by_client_id(client, venue_id)
            if row is None:
                return None
            return self._parse_algo_result(row, client_order_id=client_order_id)
        row = await self._algo_row_by_client_id(client, venue_id)
        if row is not None:
            return self._parse_algo_result(row, client_order_id=client_order_id)
        return await super().get_order_by_client_id(client_order_id)

    def parse_order_result(
        self,
        entry: Mapping[str, object],
        *,
        client_order_id: str,
        fallback_time: datetime,
    ) -> OrderResult:
        """Build an order result, recovering the algo id ccxt drops on create."""
        info = entry.get("info")
        if isinstance(info, Mapping) and entry.get("id") in (None, ""):
            # The algo create reply nests the order under ``data.rows[0]``.
            row: Mapping[str, object] = info
            rows = info.get("rows")
            if isinstance(rows, list) and rows and isinstance(rows[0], Mapping):
                row = rows[0]
            algo_id = (
                row.get("algo_order_id")
                or row.get("algoOrderId")
                or row.get("order_id")
                or row.get("orderId")
            )
            if algo_id not in (None, ""):
                entry = {**entry, "id": str(algo_id)}
        return super().parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=fallback_time,
        )

    def _algo_order_entry(self, row: Mapping[str, object]) -> Mapping[str, object] | None:
        """Normalize one raw algo row into a CCXT-order-shaped entry."""
        normalized = self._normalize_entry({"info": dict(row)})
        return normalized

    def _parse_algo_result(self, row: Mapping[str, object], *, client_order_id: str) -> OrderResult:
        """Build an order result from one raw algo row."""
        entry = self._algo_order_entry(row)
        if entry is None:
            raise PlatformError("WOOFi Pro algo row could not be normalized")
        return parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
            exchange_id=_EXCHANGE_ID,
        )

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        """Cancel one order by client id across regular and algo spaces."""
        adapter = self._adapter
        venue_id = self.to_venue_client_order_id(client_order_id)
        row = await self._algo_row_by_client_id(client, venue_id)
        if row is not None:
            algo_id = (
                row.get("algo_order_id")
                or row.get("algoOrderId")
                or row.get("order_id")
                or row.get("orderId")
            )
            venue_symbol = row.get("symbol")
            if algo_id in (None, "") or not venue_symbol:
                raise PlatformError("WOOFi Pro algo order row lacks id or symbol")
            await adapter._call(
                "cancel_order",
                lambda: client.fetch2(
                    "algo/order",
                    ["v1", "private"],
                    "DELETE",
                    {"order_id": algo_id, "symbol": venue_symbol},
                ),
            )
            adapter._order_refs.pop(client_order_id, None)
            result = await self.get_order_by_client_id(client_order_id)
            if result is None:
                raise OrderNotFoundError(
                    f"Order {client_order_id} was cancelled but could not be re-queried"
                )
            return result
        # Regular orders: ccxt requires the unified symbol for a plain cancel.
        hint = adapter._order_hints.get(client_order_id)
        if hint is None:
            raise PlatformError(
                "WOOFi Pro regular-order cancel requires the order's instrument "
                "hint; the order was not placed in this session"
            )
        await adapter._call(
            "cancel_order",
            lambda: client.cancel_order(venue_id, hint.symbol, {"clientOrderId": venue_id}),
        )
        adapter._order_refs.pop(client_order_id, None)
        result = await self.get_order_by_client_id(client_order_id)
        if result is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        return result

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission across both order spaces."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = self.to_venue_client_order_id(context.client_order_id)
        row = await self._algo_row_by_client_id(client, venue_id)
        if row is not None:
            result = self._parse_algo_result(row, client_order_id=context.client_order_id)
            return OrderResolution(kind=OrderResolutionKind.FOUND, result=result)
        return await super().recover_order(context)

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a venue snapshot across both order spaces."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = self.to_venue_client_order_id(context.client_order_id)
        row = await self._algo_row_by_client_id(client, venue_id)
        if row is None:
            return await super().fetch_platform_order_snapshot(context)
        entry = self._algo_order_entry(row)
        if entry is None:
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id=_EXCHANGE_ID
        )

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return open orders across the regular and algo spaces."""
        # Orderly pages by a 1-based ``page`` param; the shared offset scheme
        # would re-read page one forever.
        entries = await fetch_pages(
            lambda offset: self._adapter._call(
                "fetch_open_orders",
                lambda: client.fetch_open_orders(
                    None,
                    None,
                    PAGE_SIZE,
                    {"page": offset // PAGE_SIZE + 1},
                ),
            ),
            page_size=PAGE_SIZE,
            max_pages=MAX_PAGES,
            label="fetch_open_orders",
        )
        response = await self._adapter._call(
            "fetch2",
            lambda: client.fetch2("algo/orders", ["v1", "private"], "GET"),
        )
        for row in _algo_entries(response):
            if row.get("parent_algo_order_id") not in (None, 0, "0"):
                continue
            algo_type = row.get("algo_type")
            if isinstance(algo_type, str) and algo_type in _PROTECTION_ALGO_TYPES:
                continue
            status = str(row.get("algo_status") or row.get("root_algo_status") or "").upper()
            if status not in _ACTIVE_ALGO_STATUSES:
                continue
            venue_symbol = row.get("symbol")
            unified = self._unified_symbol(str(venue_symbol)) if venue_symbol else None
            if unified is None:
                continue
            entries.append({"symbol": unified, "info": dict(row)})
        return entries

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch recent trades grouped by client order id.

        Same shape as the shared implementation, but both listings page by
        the venue's 1-based ``page`` param instead of an offset the venue
        would ignore.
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

        def page_params(offset: int) -> dict[str, object]:
            return {"page": offset // PAGE_SIZE + 1}

        trades = await fetch_pages(
            lambda offset: adapter._call(
                "fetch_my_trades",
                lambda: client.fetch_my_trades(None, since_ms, PAGE_SIZE, page_params(offset)),
            ),
            page_size=PAGE_SIZE,
            max_pages=MAX_PAGES,
            label="fetch_my_trades",
        )
        if not trades:
            return {}
        id_map = {platform_id: client_id for client_id, platform_id in adapter._order_refs.items()}
        open_entries = await self.fetch_open_entries(client)
        id_map.update(order_id_client_map(open_entries, exchange_id=_EXCHANGE_ID))
        unresolved = any(
            trade_client_order_id(trade, exchange_id=_EXCHANGE_ID) is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved:
            closed_entries = await fetch_pages(
                lambda offset: adapter._call(
                    "fetch_closed_orders",
                    lambda: client.fetch_closed_orders(
                        None, since_ms, PAGE_SIZE, page_params(offset)
                    ),
                ),
                page_size=PAGE_SIZE,
                max_pages=MAX_PAGES,
                label="fetch_closed_orders",
            )
            id_map.update(order_id_client_map(closed_entries, exchange_id=_EXCHANGE_ID))
        return adapter._translate_fills(client, trades, id_map)

    # ------------------------------------------------------------------
    # Position protection — native POSITIONAL_TP_SL
    # ------------------------------------------------------------------

    def _protection_profile(self, instrument: Instrument) -> bool:
        return (
            self._adapter._config.account_mode == "net"
            and instrument.asset_class is AssetClass.FUTURES
        )

    def position_protection_capability(
        self, instrument: Instrument
    ) -> PositionProtectionCapability:
        if not self._protection_profile(instrument):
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

    async def _position_entry(self, client: Any, *, symbol: str) -> Mapping[str, object] | None:
        """Return the raw position row for one unified symbol, or ``None``."""
        response = await self._adapter._call(
            "fetch_positions", lambda: client.fetch_positions([symbol])
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        for entry in response:
            if not isinstance(entry, Mapping):
                continue
            if entry.get("symbol") != symbol:
                continue
            try:
                if signed_position_quantity(entry) != 0:
                    return entry
            except PlatformError:
                continue
        return None

    async def _tpsl_rows(self, client: Any, *, venue_symbol: str) -> list[Mapping[str, object]]:
        """Return active POSITIONAL_TP_SL root rows for one venue symbol."""
        response = await self._adapter._call(
            "fetch2",
            lambda: client.fetch2(
                "algo/orders", ["v1", "private"], "GET", {"symbol": venue_symbol}
            ),
        )
        rows = []
        for row in _algo_entries(response):
            if row.get("algo_type") != "POSITIONAL_TP_SL":
                continue
            if row.get("parent_algo_order_id") not in (None, 0, "0"):
                continue
            status = str(row.get("algo_status") or row.get("root_algo_status") or "").upper()
            if status not in _ACTIVE_ALGO_STATUSES:
                continue
            rows.append(row)
        return rows

    @staticmethod
    def _parse_tpsl_row(row: Mapping[str, object]) -> ParsedProtection:
        """Parse one POSITIONAL_TP_SL row into take profit / stop loss legs."""
        take_profit: TpSlAttachment | None = None
        stop_loss: TpSlAttachment | None = None
        for child in _child_orders(row):
            leg_type = child.get("algo_type")
            trigger = child.get("trigger_price")
            if trigger in (None, ""):
                continue
            try:
                price = as_decimal(trigger, field="trigger_price")
            except ValueError:
                continue
            if price <= 0:
                continue
            attachment = TpSlAttachment(trigger_price=price)
            if leg_type == "TAKE_PROFIT":
                take_profit = attachment
            elif leg_type == "STOP_LOSS":
                stop_loss = attachment
        return ParsedProtection(
            take_profit=take_profit,
            stop_loss=stop_loss,
            take_profit_basis=TrailingBasis.MARK if take_profit else None,
            stop_loss_basis=TrailingBasis.MARK if stop_loss else None,
        )

    async def _read_tpsl(self, client: Any, *, venue_symbol: str) -> ParsedProtection:
        rows = await self._tpsl_rows(client, venue_symbol=venue_symbol)
        return self.read_protection(rows, self._parse_tpsl_row)

    async def _cancel_tpsl_rows(self, client: Any, rows: list[Mapping[str, object]]) -> None:
        for row in rows:
            algo_id = row.get("algo_order_id")
            venue_symbol = row.get("symbol")
            if algo_id in (None, "") or not venue_symbol:
                continue

            async def cancel_one(
                venue_order_id: object = algo_id,
                venue_market: object = venue_symbol,
            ) -> Any:
                return await client.fetch2(
                    "algo/order",
                    ["v1", "private"],
                    "DELETE",
                    {"order_id": venue_order_id, "symbol": venue_market},
                )

            try:
                await self._adapter._call("cancel_order", cancel_one)
            except OrderNotFoundError:
                continue

    async def _place_tpsl(
        self,
        client: Any,
        *,
        venue_symbol: str,
        close_side: str,
        take_profit_price: str | None,
        stop_loss_price: str | None,
    ) -> None:
        """Create one POSITIONAL_TP_SL algo order for the open position."""
        children: list[dict[str, object]] = []
        for leg_type, price in (
            ("TAKE_PROFIT", take_profit_price),
            ("STOP_LOSS", stop_loss_price),
        ):
            if price is None:
                continue
            children.append(
                {
                    "symbol": venue_symbol,
                    "algo_type": leg_type,
                    "side": close_side,
                    "type": "CLOSE_POSITION",
                    "trigger_price": price,
                    "trigger_price_type": "MARK_PRICE",
                    "reduce_only": True,
                }
            )
        if not children:
            return
        payload: dict[str, object] = {
            "symbol": venue_symbol,
            "algo_type": "POSITIONAL_TP_SL",
            "trigger_price_type": "MARK_PRICE",
            "child_orders": children,
        }
        await self._adapter._call(
            "place_order",
            lambda: client.fetch2("algo/order", ["v1", "private"], "POST", payload),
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
        """Set or reprice native position protection on one WOOFi Pro position.

        The venue keeps one POSITIONAL_TP_SL per symbol per side, so a modify
        cancels the existing structure and recreates it with merged prices;
        an unmentioned side keeps its current trigger.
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
        venue_symbol = _venue_symbol(client, symbol)
        entry = await self._position_entry(client, symbol=symbol)
        if entry is None:
            rows = await self._tpsl_rows(client, venue_symbol=venue_symbol)
            await self._cancel_tpsl_rows(client, rows)
            raise OrderNotFoundError(position_id)
        quantity = signed_position_quantity(entry)

        current = await self._read_tpsl(client, venue_symbol=venue_symbol)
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

        rows = await self._tpsl_rows(client, venue_symbol=venue_symbol)
        await self._cancel_tpsl_rows(client, rows)
        close_side = "SELL" if quantity > 0 else "BUY"
        await self._place_tpsl(
            client,
            venue_symbol=venue_symbol,
            close_side=close_side,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
        )

    async def get_position_tpsl(
        self, instrument: Instrument, position_id: str
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read protection from the POSITIONAL_TP_SL structure."""
        if not self._protection_profile(instrument):
            return await super().get_position_tpsl(instrument, position_id)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        venue_symbol = _venue_symbol(client, symbol)
        entry = await self._position_entry(client, symbol=symbol)
        if entry is None:
            return None
        parsed = await self._read_tpsl(client, venue_symbol=venue_symbol)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides; the kept side is re-placed."""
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
        venue_symbol = _venue_symbol(client, symbol)
        rows = await self._tpsl_rows(client, venue_symbol=venue_symbol)
        if not rows:
            return
        parsed = self.read_protection(rows, self._parse_tpsl_row)
        clear_tp = take_profit and parsed.take_profit is not None
        clear_sl = stop_loss and parsed.stop_loss is not None
        if not clear_tp and not clear_sl:
            return
        remaining_tp = None if clear_tp else parsed.take_profit
        remaining_sl = None if clear_sl else parsed.stop_loss

        entry = await self._position_entry(client, symbol=symbol)
        flat = entry is None
        if not flat:
            assert entry is not None
            await self.validate_protection_prices(
                instrument,
                signed_position_quantity(entry),
                take_profit=remaining_tp,
                stop_loss=remaining_sl,
                take_profit_basis=None if clear_tp else parsed.take_profit_basis,
                stop_loss_basis=None if clear_sl else parsed.stop_loss_basis,
            )

        await self._cancel_tpsl_rows(client, rows)
        if flat or (remaining_tp is None and remaining_sl is None):
            return
        assert entry is not None
        quantity = signed_position_quantity(entry)
        await self._place_tpsl(
            client,
            venue_symbol=venue_symbol,
            close_side="SELL" if quantity > 0 else "BUY",
            take_profit_price=self.protection_price(client, symbol, remaining_tp),
            stop_loss_price=self.protection_price(client, symbol, remaining_sl),
        )
