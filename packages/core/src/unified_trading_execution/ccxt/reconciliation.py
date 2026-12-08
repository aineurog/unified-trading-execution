"""Stateless reconciliation mapping for the CCXT adapter.

Open orders and fills cross the adapter boundary without any UTE owned identity.
An order keyed by a round tripped client order id joins core's persisted record;
an order whose venue identity cannot be mapped is surfaced under a namespaced
``ccxt-...`` key so core applies its orphan policy instead of losing it. Fills
are keyed by the join from the venue order id to the client order id; a trade
whose order cannot be joined keeps a namespaced key so the venue execution id
still reconciles by identity.

OKX trigger orders are translated from the algo shape: the trigger price comes
from the raw ``triggerPx`` string, and a ``-1`` order price sentinel means the
trigger fires a market order. A trigger child order joins back to its parent's
client id through the child's ``linkedAlgoOrd`` and the algo id listing.

Pagination never turns a truncated window into an empty result: exceeding the
page budget raises, and a venue that ignores the offset raises rather than
returning a partial page as if it were complete.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal

from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import entry_client_order_id, map_order_status
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.types.enums import (
    OrderSide,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    FillRecord,
    OrderRecord,
    PlatformOrderSnapshot,
)

PAGE_SIZE = 50
MAX_PAGES = 20
FILL_LOOKBACK_MARGIN_MS = 60_000

_TIME_IN_FORCE = {
    "GTC": TimeInForce.GTC,
    "IOC": TimeInForce.IOC,
    "FOK": TimeInForce.FOK,
    "DAY": TimeInForce.DAY,
    "GTD": TimeInForce.GTD,
}
_SIDES = {"buy": OrderSide.BUY, "sell": OrderSide.SELL}
# OKX reports algo orders under these raw ``ordType`` values. Only ``trigger``
# is a user stop order; ``conditional``/``oco`` are attached protection.
_OKX_ALGO_ORDER_TYPES = frozenset(
    {"trigger", "conditional", "oco", "move_order_stop", "twap", "iceberg"}
)


def translate_open_order(
    entry: Mapping[str, object],
    *,
    instrument: Instrument,
    fallback_time: datetime,
    exchange_id: str | None = None,
) -> OrderRecord | None:
    """Build an :class:`OrderRecord` from a CCXT open order entry.

    Returns ``None`` for an entry this profile cannot represent (a take profit
    or otherwise attached protection order); such an order is not a user order
    and must not be imported as one. A structurally invalid entry raises so the
    caller can log and skip it rather than abort the whole snapshot.

    OKX trigger orders arrive from the algo endpoint with ``ordType=trigger``,
    a trigger price in ``info.triggerPx``, and a ``-1`` order price sentinel for
    a market fill; that shape is translated here instead of the regular one.
    """
    if fallback_time.tzinfo is None:
        raise ValueError("fallback_time must be timezone-aware (UTC)")

    platform_order_id = _required_string(entry.get("id"), "order id")
    client_order_id = entry_client_order_id(entry, exchange_id=exchange_id)
    if not isinstance(client_order_id, str) or not client_order_id.strip():
        client_order_id = f"ccxt-{platform_order_id}"

    if exchange_id == "bitget":
        if _is_bitget_uta_protection(entry):
            return None
        entry = _bitget_normalized_amount(entry)

    if exchange_id == "okx":
        shape = _okx_order_shape(entry, platform_order_id)
        if shape is None:
            return None
        order_type, stop_price, price, time_in_force = shape
    elif exchange_id == "bitget" and _bitget_plan_type(entry) is not None:
        shape = _bitget_plan_shape(entry, platform_order_id)
        if shape is None:
            return None
        order_type, stop_price, price, time_in_force = shape
    else:
        take_profit_price = _optional_positive(entry.get("takeProfitPrice"), "takeProfitPrice")
        if take_profit_price is not None:
            return None
        stop_price = _optional_positive(entry.get("stopLossPrice"), "stopLossPrice")
        if stop_price is None:
            stop_price = _optional_positive(entry.get("triggerPrice"), "triggerPrice")
        order_type = _open_order_type(entry.get("type"), stop_price=stop_price)
        price = _optional_positive(entry.get("price"), "price")
        if order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and price is None:
            raise PlatformError(f"CCXT limit order {platform_order_id} is missing a price")
        time_in_force = _time_in_force(entry.get("timeInForce"))

    raw_side = entry.get("side")
    side = _SIDES.get(raw_side) if isinstance(raw_side, str) else None
    if side is None:
        raise PlatformError(f"CCXT order {platform_order_id} has an unknown side")

    quantity = _required_positive(entry.get("amount"), "amount")
    filled = _non_negative(entry.get("filled"), "filled")
    average = _optional_positive(entry.get("average"), "average")

    created_at = _timestamp_ms(entry.get("timestamp")) or fallback_time
    updated_at = _timestamp_ms(entry.get("lastUpdateTimestamp")) or created_at

    return OrderRecord(
        instrument=instrument,
        order_type=order_type,
        side=side,
        quantity=quantity,
        time_in_force=time_in_force,
        client_order_id=client_order_id,
        price=price,
        stop_price=stop_price,
        reduce_only=_truthy(entry.get("reduceOnly")),
        client_tag=None,
        take_profit=None,
        stop_loss=None,
        platform_order_id=platform_order_id,
        status=map_order_status(entry, exchange_id=exchange_id),
        filled_quantity=filled,
        average_fill_price=average,
        correlation_id=client_order_id,
        created_at=created_at,
        updated_at=updated_at,
    )


def translate_trade(
    entry: Mapping[str, object],
    *,
    instrument: Instrument,
    client_order_id: str,
) -> FillRecord:
    """Build a :class:`FillRecord` from one CCXT trade entry."""
    platform_fill_id = _required_string(entry.get("id"), "trade id")
    fill_quantity = _required_positive(entry.get("amount"), "amount")
    fill_price = _required_positive(entry.get("price"), "price")
    fill_timestamp = _timestamp_ms(entry.get("timestamp"))
    if fill_timestamp is None:
        raise PlatformError(f"CCXT trade {platform_fill_id} is missing a timestamp")

    fee_currency, fee_amount = _fee(entry.get("fee"))

    return FillRecord(
        client_order_id=client_order_id,
        platform_fill_id=platform_fill_id,
        instrument=instrument,
        fill_quantity=fill_quantity,
        fill_price=fill_price,
        fill_timestamp=fill_timestamp,
        fee_currency=fee_currency,
        fee_amount=fee_amount,
        correlation_id=client_order_id,
    )


def to_platform_order_snapshot(
    entry: Mapping[str, object],
    *,
    fallback_time: datetime,
    exchange_id: str | None = None,
) -> PlatformOrderSnapshot:
    """Build a :class:`PlatformOrderSnapshot` from a CCXT order entry."""
    if fallback_time.tzinfo is None:
        raise ValueError("fallback_time must be timezone-aware (UTC)")

    platform_order_id = _required_string(entry.get("id"), "order id")
    client_order_id = entry_client_order_id(entry, exchange_id=exchange_id)
    if not isinstance(client_order_id, str) or not client_order_id.strip():
        client_order_id = None

    updated_at = (
        _timestamp_ms(entry.get("lastUpdateTimestamp"))
        or _timestamp_ms(entry.get("timestamp"))
        or fallback_time
    )
    return PlatformOrderSnapshot(
        platform_order_id=platform_order_id,
        status=map_order_status(entry, exchange_id=exchange_id),
        filled_quantity=_non_negative(entry.get("filled"), "filled"),
        average_fill_price=_optional_positive(entry.get("average"), "average"),
        updated_at=updated_at,
        platform_client_order_id=client_order_id,
    )


def order_id_client_map(entries: object, *, exchange_id: str | None = None) -> dict[str, str]:
    """Map each venue order id to its client order id when both are present."""
    if not isinstance(entries, (list, tuple)):
        raise PlatformError("CCXT order page did not return a list")
    mapping: dict[str, str] = {}
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        platform_order_id = entry.get("id")
        client_order_id = entry_client_order_id(entry, exchange_id=exchange_id)
        if (
            isinstance(platform_order_id, str)
            and platform_order_id.strip()
            and isinstance(client_order_id, str)
            and client_order_id.strip()
        ):
            mapping[platform_order_id] = client_order_id
    return mapping


def linked_algo_order_id(entry: Mapping[str, object]) -> str | None:
    """Return the parent algo order id a trigger child order was created by."""
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return None
    linked = info.get("linkedAlgoOrd")
    if not isinstance(linked, Mapping):
        return None
    algo_id = linked.get("algoId")
    if isinstance(algo_id, str) and algo_id.strip():
        return algo_id
    return None


def linked_algo_client_map(
    entries: object,
    algo_client_map: Mapping[str, str],
) -> dict[str, str]:
    """Map a trigger child order id to the client id of its parent algo order.

    OKX files the fill of a fired trigger under the child order, whose id is
    unrelated to the algo id the adapter sent. The child's ``linkedAlgoOrd``
    joins it back through the algo id map built from trigger listings.
    """
    if not isinstance(entries, (list, tuple)):
        raise PlatformError("CCXT order page did not return a list")
    mapping: dict[str, str] = {}
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        platform_order_id = entry.get("id")
        if not isinstance(platform_order_id, str) or not platform_order_id.strip():
            continue
        algo_id = linked_algo_order_id(entry)
        if algo_id is None:
            continue
        client_order_id = algo_client_map.get(algo_id)
        if client_order_id is not None:
            mapping[platform_order_id] = client_order_id
    return mapping


def trade_order_id(entry: Mapping[str, object]) -> str | None:
    """Return the venue order id a trade was executed against."""
    order_id = entry.get("order")
    if isinstance(order_id, str) and order_id.strip():
        return order_id
    return None


def trade_client_order_id(
    entry: Mapping[str, object],
    *,
    exchange_id: str | None = None,
) -> str | None:
    """Return the client order id a trade carries, when the venue provides it."""
    client_order_id = entry_client_order_id(entry, exchange_id=exchange_id)
    if isinstance(client_order_id, str) and client_order_id.strip():
        return client_order_id
    return None


def fill_client_order_id(
    trade: Mapping[str, object],
    id_map: Mapping[str, str],
    *,
    exchange_id: str | None = None,
) -> str:
    """Resolve the key a fill is filed under.

    The trade's own client order id wins. Otherwise the venue order id is joined
    through *id_map*. An unjoinable trade keeps a namespaced venue key so core
    still reconciles the execution by ``platform_fill_id``.
    """
    own = trade_client_order_id(trade, exchange_id=exchange_id)
    if own is not None:
        return own
    order_id = trade_order_id(trade)
    if order_id is not None:
        return id_map.get(order_id, f"ccxt-{order_id}")
    fill_id = _required_string(trade.get("id"), "trade id")
    return f"ccxt-trade-{fill_id}"


async def fetch_pages(
    fetch_page: Callable[[int], Awaitable[object]],
    *,
    page_size: int,
    max_pages: int,
    label: str,
) -> list[Mapping[str, object]]:
    """Collect every page from an offset paged venue endpoint.

    ``fetch_page(offset)`` returns one page. Collection stops on a short page.
    A full page that adds no new venue id means the endpoint ignored the offset;
    that and exhausting *max_pages* raise rather than report a partial result.
    """
    items: list[Mapping[str, object]] = []
    seen: set[object] = set()
    for _ in range(max_pages):
        page = await fetch_page(len(items))
        if not isinstance(page, (list, tuple)):
            raise PlatformError(f"CCXT {label} did not return a list")
        if not page:
            return items
        added = 0
        for entry in page:
            if not isinstance(entry, Mapping):
                raise PlatformError(f"CCXT {label} returned a non mapping entry")
            identity = entry.get("id")
            key = identity if isinstance(identity, str) and identity else repr(entry)
            if key not in seen:
                seen.add(key)
                items.append(entry)
                added += 1
        if len(page) < page_size:
            return items
        if added == 0:
            raise PlatformError(
                f"CCXT {label} pagination made no progress; refusing a partial result"
            )
    raise PlatformError(f"CCXT {label} exceeded {max_pages} pages; refusing a partial result")


def _okx_order_shape(
    entry: Mapping[str, object],
    platform_order_id: str,
) -> tuple[OrderType, Decimal | None, Decimal | None, TimeInForce] | None:
    """Return the order type, stop, price, and time in force for an OKX entry.

    ``None`` marks an algo order other than a plain trigger (attached
    protection), which is not a user order. A regular entry ignores attached
    take profit or stop loss fields, because OKX models those as separate algo
    orders rather than as the order type itself.
    """
    info_value = entry.get("info")
    info: Mapping[str, object] = info_value if isinstance(info_value, Mapping) else {}
    raw_ord_type = info.get("ordType")
    if isinstance(raw_ord_type, str) and raw_ord_type in _OKX_ALGO_ORDER_TYPES:
        if raw_ord_type != "trigger":
            return None
        stop_price = _okx_trigger_price(entry, info)
        if stop_price is None:
            raise PlatformError(f"OKX trigger order {platform_order_id} is missing a trigger price")
        price = _okx_trigger_order_price(entry)
        order_type = OrderType.STOP_LIMIT if price is not None else OrderType.STOP
        # CCXT overrides ordType to trigger before the ioc/fok branch, so the
        # venue ignores the unified time in force for trigger orders.
        return order_type, stop_price, price, TimeInForce.GTC

    order_type = _open_order_type(entry.get("type"), stop_price=None)
    price = _optional_positive(entry.get("price"), "price")
    if order_type is OrderType.LIMIT and price is None:
        raise PlatformError(f"CCXT limit order {platform_order_id} is missing a price")
    return order_type, None, price, _time_in_force(entry.get("timeInForce"))


def _okx_trigger_price(
    entry: Mapping[str, object],
    info: Mapping[str, object],
) -> Decimal | None:
    raw = info.get("triggerPx")
    if isinstance(raw, str) and raw.strip():
        return _required_positive(raw, "trigger price")
    return _optional_positive(entry.get("triggerPrice"), "triggerPrice")


def _okx_trigger_order_price(entry: Mapping[str, object]) -> Decimal | None:
    raw = entry.get("price")
    if raw is None or raw == "":
        return None
    if isinstance(raw, str):
        if raw.strip() in ("", "-1"):
            return None
        return _optional_positive(raw, "price")
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise PlatformError(f"CCXT entry has an invalid price: {raw!r}")
    if raw <= 0:
        return None
    return _decimal(raw, "price")


def _is_bitget_uta_protection(entry: Mapping[str, object]) -> bool:
    """Return whether *entry* is a Bitget UTA position TPSL strategy order.

    The UTA strategy listing reports attached protection with ``type=tpsl`` and
    no ``planType``, unlike the classic ``profit_loss`` plan shape. It is venue
    protection, not a user order, so it is never imported.
    """
    info = entry.get("info")
    return isinstance(info, Mapping) and info.get("type") == "tpsl"


def _bitget_plan_type(entry: Mapping[str, object]) -> str | None:
    """Return the raw Bitget ``planType`` of a plan order entry, if any."""
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return None
    plan_type = info.get("planType")
    if isinstance(plan_type, str) and plan_type.strip():
        return plan_type.strip()
    return None


def _bitget_plan_shape(
    entry: Mapping[str, object],
    platform_order_id: str,
) -> tuple[OrderType, Decimal | None, Decimal | None, TimeInForce] | None:
    """Return the order shape for a Bitget plan order entry.

    ``None`` marks a plan order this profile does not model (position TP/SL,
    trailing, or any plan type other than ``normal_plan``); it is venue
    protection, not a user order. A ``normal_plan`` entry is the user's own
    trigger order: the unified ``triggerPrice`` is the stop and the unified
    ``price`` (the venue ``executePrice``) makes it a stop limit when present.
    """
    if _bitget_plan_type(entry) != "normal_plan":
        return None
    stop_price = _optional_positive(entry.get("triggerPrice"), "triggerPrice")
    if stop_price is None:
        raise PlatformError(f"Bitget plan order {platform_order_id} is missing a trigger price")
    price = _optional_positive(entry.get("price"), "price")
    order_type = OrderType.STOP_LIMIT if price is not None else OrderType.STOP
    return order_type, stop_price, price, TimeInForce.GTC


def _bitget_normalized_amount(entry: Mapping[str, object]) -> Mapping[str, object]:
    """Return *entry* with ``amount`` filled from ``info.qty`` when absent.

    Bitget reports ``amount=None`` on market and IOC order pushes even though
    ``info.qty`` carries the size; limit orders populate ``amount`` normally.
    Normalizing once keeps every downstream read consistent.
    """
    if entry.get("amount") is not None:
        return entry
    info = entry.get("info")
    qty = info.get("qty") if isinstance(info, Mapping) else None
    if qty is None:
        return entry
    merged = dict(entry)
    merged["amount"] = qty
    return merged


def _open_order_type(raw_type: object, *, stop_price: Decimal | None) -> OrderType:
    if raw_type == "market":
        return OrderType.STOP if stop_price is not None else OrderType.MARKET
    if raw_type == "limit":
        return OrderType.STOP_LIMIT if stop_price is not None else OrderType.LIMIT
    raise PlatformError(f"CCXT order has an unsupported type {raw_type!r}")


def _time_in_force(raw: object) -> TimeInForce:
    if raw is None or raw == "":
        return TimeInForce.GTC
    if not isinstance(raw, str):
        raise PlatformError(f"CCXT order has an invalid time in force {raw!r}")
    time_in_force = _TIME_IN_FORCE.get(raw.strip().upper())
    if time_in_force is None:
        raise PlatformError(f"CCXT order has an unsupported time in force {raw!r}")
    return time_in_force


def _fee(raw: object) -> tuple[str | None, Decimal | None]:
    if not isinstance(raw, Mapping):
        return None, None
    currency = raw.get("currency")
    if not isinstance(currency, str) or not currency.strip():
        currency = None
    amount = raw.get("cost")
    if amount is None or amount == "":
        return currency, None
    return currency, _decimal(amount, "fee cost")


def _truthy(value: object) -> bool:
    return value is True or (isinstance(value, str) and value.strip().lower() == "true")


def _required_string(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise PlatformError(f"CCXT entry is missing its {field}")
    return value


def _decimal(value: object, field: str) -> Decimal:
    try:
        return as_decimal(value, field=field)
    except ValueError as exc:
        raise PlatformError(f"CCXT entry has invalid {field}: {value!r}") from exc


def _required_positive(value: object, field: str) -> Decimal:
    parsed = _decimal(value, field)
    if parsed <= 0:
        raise PlatformError(f"CCXT entry has a non positive {field}: {parsed}")
    return parsed


def _optional_positive(value: object, field: str) -> Decimal | None:
    if value is None or value == "":
        return None
    parsed = _decimal(value, field)
    if parsed < 0:
        raise PlatformError(f"CCXT entry has a negative {field}: {parsed}")
    return parsed if parsed > 0 else None


def _non_negative(value: object, field: str) -> Decimal:
    if value is None or value == "":
        return Decimal("0")
    parsed = _decimal(value, field)
    if parsed < 0:
        raise PlatformError(f"CCXT entry has a negative {field}: {parsed}")
    return parsed


def _timestamp_ms(value: object) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise PlatformError(f"CCXT entry has an invalid timestamp: {value!r}")
    try:
        milliseconds = int(value)
    except (TypeError, ValueError) as exc:
        raise PlatformError(f"CCXT entry has an invalid timestamp: {value!r}") from exc
    if milliseconds <= 0:
        return None
    try:
        return datetime.fromtimestamp(milliseconds / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise PlatformError(f"CCXT entry has an invalid timestamp: {value!r}") from exc
