"""Kraken spot behavior.

Kraken accepts a dashed or plain UUID verbatim as ``cl_ord_id`` (or short free
text), cancels and looks an order up with the plain CCXT endpoints, and is the
only reviewed profile that certifies order amendment. Everything else is the
unified default.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

from unified_trading_execution.ccxt.orders import (
    parse_order_result,
    to_kraken_client_order_id,
)
from unified_trading_execution.ccxt.venues.base import VenueBehavior
from unified_trading_execution.errors import (
    OrderNotFoundError,
    PlatformError,
    UnsupportedOrderTypeError,
)
from unified_trading_execution.types.enums import OrderStatus
from unified_trading_execution.types.order import OrderModification, OrderResult


class KrakenSpotBehavior(VenueBehavior):
    """Kraken spot divergences: client id shape and limit order amendment."""

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        return to_kraken_client_order_id(client_order_id)

    async def modify_order(self, modification: OrderModification) -> OrderResult:
        """Amend a resting Kraken spot limit order.

        Only price and quantity changes are supported; stop price and attached
        take profit or stop loss are rejected. The current order is fetched
        first and must still be unfilled and open, so a fill race cannot turn an
        amendment into a different order.
        """
        if (
            modification.stop_price is not None
            or modification.take_profit is not None
            or modification.stop_loss is not None
        ):
            raise UnsupportedOrderTypeError(
                "Kraken spot only supports price and quantity order modification"
            )
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_kraken_client_order_id(modification.client_order_id)
        entry = await adapter._find_entry(client, modification.client_order_id, venue_id)
        if entry is None:
            raise OrderNotFoundError(modification.client_order_id)
        _require_plain_limit_order(entry)
        current = parse_order_result(
            entry,
            client_order_id=modification.client_order_id,
            fallback_time=datetime.now(UTC),
            exchange_id="kraken",
        )
        if current.status is not OrderStatus.OPEN or current.filled_quantity != 0:
            raise UnsupportedOrderTypeError(
                "Kraken spot can only amend an unfilled resting limit order"
            )
        platform_id = current.platform_order_id
        symbol = entry.get("symbol")
        side = entry.get("side")
        if platform_id is None:
            raise PlatformError("CCXT order lookup returned no platform id")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("CCXT order lookup returned no symbol")
        if side not in ("buy", "sell"):
            raise PlatformError("CCXT order lookup returned an invalid side")
        amount = (
            adapter._format_amount(client, symbol, modification.quantity)
            if modification.quantity is not None
            else None
        )
        price = (
            adapter._format_price(client, symbol, modification.price)
            if modification.price is not None
            else None
        )
        await adapter._call(
            "modify_order",
            lambda: client.edit_order(
                platform_id,
                symbol,
                "limit",
                side,
                amount,
                price,
                {"clientOrderId": venue_id},
            ),
        )
        result = await adapter.get_order_by_client_id(modification.client_order_id)
        if result is None:
            raise OrderNotFoundError(
                f"Order {modification.client_order_id} was amended but could not be re-queried"
            )
        if result.platform_order_id is not None:
            adapter._order_refs[modification.client_order_id] = result.platform_order_id
        return result


def _require_plain_limit_order(entry: Mapping[str, object]) -> None:
    raw_type: object = None
    info = entry.get("info")
    if isinstance(info, Mapping):
        description = info.get("descr")
        if isinstance(description, Mapping):
            raw_type = description.get("ordertype")
    if raw_type is not None:
        if raw_type != "limit":
            raise UnsupportedOrderTypeError(
                f"Kraken spot can only amend plain limit orders, not {raw_type!r}"
            )
        return
    if entry.get("type") != "limit":
        raise UnsupportedOrderTypeError("Kraken spot can only amend plain limit orders")
