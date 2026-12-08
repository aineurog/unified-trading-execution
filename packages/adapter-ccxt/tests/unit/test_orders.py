"""Order request and response translation for the reviewed profiles."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from unified_trading_execution.ccxt.orders import (
    build_order_request,
    entry_client_order_id,
    from_bitget_client_order_id,
    from_okx_client_order_id,
    is_same_client_order_id,
    map_order_status,
    parse_order_result,
    to_bitget_client_order_id,
    to_kraken_client_order_id,
    to_okx_client_order_id,
    to_venue_client_order_id,
)
from unified_trading_execution.ccxt.profiles import CcxtMarketType
from unified_trading_execution.errors import (
    InvalidOrderError,
    PlatformError,
    UnsupportedOrderTypeError,
    UnsupportedProfileError,
)
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import TpSlAttachment, UnifiedOrder

CLIENT_ORDER_ID = "6d1b345e-2821-40e2-ad83-4ecb18a06876"
OKX_CLIENT_ORDER_ID = CLIENT_ORDER_ID.replace("-", "")
FALLBACK_TIME = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)

BTC_USD = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
)


def make_order(
    order_type: OrderType = OrderType.LIMIT,
    *,
    side: OrderSide = OrderSide.BUY,
    time_in_force: TimeInForce = TimeInForce.GTC,
    client_order_id: str | None = CLIENT_ORDER_ID,
    price: Decimal | None = Decimal("30000.1"),
    stop_price: Decimal | None = None,
    reduce_only: bool = False,
    position_id: str | None = None,
    take_profit: TpSlAttachment | None = None,
    stop_loss: TpSlAttachment | None = None,
) -> UnifiedOrder:
    if order_type is OrderType.MARKET:
        price = None
    if order_type is OrderType.STOP:
        stop_price = stop_price or Decimal("29000")
    if order_type is OrderType.STOP_LIMIT:
        stop_price = stop_price or Decimal("29000")
        price = price or Decimal("28900")
    expire_at = datetime(2027, 1, 1, tzinfo=UTC) if time_in_force is TimeInForce.GTD else None
    return UnifiedOrder(
        instrument=BTC_USD,
        order_type=order_type,
        side=side,
        quantity=Decimal("0.5"),
        time_in_force=time_in_force,
        client_order_id=client_order_id,
        price=price,
        stop_price=stop_price,
        reduce_only=reduce_only,
        position_id=position_id,
        take_profit=take_profit,
        stop_loss=stop_loss,
        expire_at=expire_at,
    )


def build(order: UnifiedOrder, **overrides: object):
    arguments: dict[str, object] = {
        "exchange_id": "kraken",
        "market_type": CcxtMarketType.SPOT,
        "symbol": "BTC/USD",
        "amount": "0.5",
        "price": "30000.1",
        "stop_price": "29000.0",
    }
    arguments.update(overrides)
    return build_order_request(order, **arguments)  # type: ignore[arg-type]


def build_okx(order: UnifiedOrder, **overrides: object):
    arguments: dict[str, object] = {
        "exchange_id": "okx",
        "market_type": CcxtMarketType.SWAP,
        "subtype": "linear",
        "symbol": "BTC/USD:USD",
        "amount": "0.5",
        "price": "30000.1",
        "stop_price": "29000.0",
    }
    arguments.update(overrides)
    return build_order_request(order, **arguments)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Client order IDs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (CLIENT_ORDER_ID, CLIENT_ORDER_ID),
        (CLIENT_ORDER_ID.upper(), CLIENT_ORDER_ID),
        ("DA8E4AD59B78481C93E589746B0CF91F", "da8e4ad59b78481c93e589746b0cf91f"),
        ("arb-20240509-001", "arb-20240509-001"),
        ("A" * 18, "A" * 18),
    ],
)
def test_accepted_kraken_client_order_ids(raw: str, expected: str) -> None:
    assert to_kraken_client_order_id(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "A" * 19,
        "has space",
        "arb/2024",
        "café-orders",
    ],
)
def test_rejected_kraken_client_order_ids(raw: str) -> None:
    with pytest.raises(InvalidOrderError):
        to_kraken_client_order_id(raw)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (CLIENT_ORDER_ID, OKX_CLIENT_ORDER_ID),
        (CLIENT_ORDER_ID.upper(), OKX_CLIENT_ORDER_ID),
        ("DA8E4AD59B78481C93E589746B0CF91F", "da8e4ad59b78481c93e589746b0cf91f"),
    ],
)
def test_accepted_okx_client_order_ids(raw: str, expected: str) -> None:
    assert to_okx_client_order_id(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "arb-20240509-001",
        "A" * 31,
        "A" * 33,
        "has space",
        "café-orders",
    ],
)
def test_rejected_okx_client_order_ids(raw: str) -> None:
    with pytest.raises(InvalidOrderError, match="never truncates"):
        to_okx_client_order_id(raw)


def test_okx_client_order_id_round_trips_to_the_dashed_uuid() -> None:
    venue_id = to_okx_client_order_id(CLIENT_ORDER_ID)

    assert from_okx_client_order_id(venue_id) == CLIENT_ORDER_ID


def test_from_okx_client_order_id_leaves_non_hex_verbatim() -> None:
    assert from_okx_client_order_id("not-a-uuid") == "not-a-uuid"


def test_venue_client_order_id_dispatches_by_exchange() -> None:
    assert to_venue_client_order_id("kraken", CLIENT_ORDER_ID) == CLIENT_ORDER_ID
    assert to_venue_client_order_id("okx", CLIENT_ORDER_ID) == OKX_CLIENT_ORDER_ID

    with pytest.raises(UnsupportedProfileError):
        to_venue_client_order_id("bybit", CLIENT_ORDER_ID)


def test_okx_entry_reads_the_algo_client_id_first() -> None:
    entry = {
        "clientOrderId": "unused",
        "info": {"algoClOrdId": OKX_CLIENT_ORDER_ID, "clOrdId": ""},
    }

    assert entry_client_order_id(entry, exchange_id="okx") == CLIENT_ORDER_ID


def test_okx_entry_prefers_the_unified_client_id_over_the_regular_raw_id() -> None:
    entry = {"clientOrderId": OKX_CLIENT_ORDER_ID, "info": {"clOrdId": "A" * 32}}

    assert entry_client_order_id(entry, exchange_id="okx") == CLIENT_ORDER_ID


def test_okx_entry_falls_back_to_the_raw_regular_id() -> None:
    entry = {"info": {"clOrdId": OKX_CLIENT_ORDER_ID}}

    assert entry_client_order_id(entry, exchange_id="okx") == CLIENT_ORDER_ID


def test_okx_entry_without_any_client_id_is_none() -> None:
    entry = {"info": {"clOrdId": ""}}

    assert entry_client_order_id(entry, exchange_id="okx") is None


def test_okx_ids_compare_across_dashed_and_plain_shapes() -> None:
    assert is_same_client_order_id(OKX_CLIENT_ORDER_ID, CLIENT_ORDER_ID, exchange_id="okx")
    assert is_same_client_order_id(CLIENT_ORDER_ID, CLIENT_ORDER_ID, exchange_id="okx")
    assert not is_same_client_order_id("A" * 32, CLIENT_ORDER_ID, exchange_id="okx")
    assert not is_same_client_order_id(None, CLIENT_ORDER_ID, exchange_id="okx")


# ---------------------------------------------------------------------------
# Request mapping
# ---------------------------------------------------------------------------


def test_market_order_has_no_price_or_stop() -> None:
    request = build(make_order(OrderType.MARKET, side=OrderSide.SELL))

    assert request.order_type == "market"
    assert request.side == "sell"
    assert request.amount == "0.5"
    assert request.price is None
    assert request.params == {"clientOrderId": CLIENT_ORDER_ID}


def test_limit_order_carries_price_and_no_conditional_namespace() -> None:
    request = build(make_order(OrderType.LIMIT))

    assert request.order_type == "limit"
    assert request.side == "buy"
    assert request.price == "30000.1"
    assert request.params == {"clientOrderId": CLIENT_ORDER_ID}


def test_limit_ioc_maps_to_time_in_force() -> None:
    request = build(make_order(OrderType.LIMIT, time_in_force=TimeInForce.IOC))

    assert request.params["timeInForce"] == "IOC"


def test_stop_order_uses_stop_loss_namespace() -> None:
    request = build(make_order(OrderType.STOP, side=OrderSide.SELL))

    assert request.order_type == "market"
    assert request.price is None
    assert request.params["stopLossPrice"] == "29000.0"


def test_stop_limit_order_uses_stop_loss_namespace_and_price() -> None:
    request = build(make_order(OrderType.STOP_LIMIT))

    assert request.order_type == "limit"
    assert request.price == "30000.1"
    assert request.params["stopLossPrice"] == "29000.0"


def test_formatted_values_are_passed_through_verbatim() -> None:
    request = build(
        make_order(OrderType.LIMIT),
        amount="0.00012345",
        price="30000.00000001",
    )

    assert request.amount == "0.00012345"
    assert request.price == "30000.00000001"
    assert "e" not in request.amount.lower()


def test_missing_client_order_id_is_rejected() -> None:
    with pytest.raises(InvalidOrderError, match="client_order_id"):
        build(make_order(client_order_id=None))


def test_reduce_only_is_rejected_for_spot() -> None:
    with pytest.raises(UnsupportedOrderTypeError, match="reduce_only"):
        build(make_order(reduce_only=True))


def test_position_id_is_rejected_for_spot() -> None:
    with pytest.raises(UnsupportedOrderTypeError, match="position_id"):
        build(make_order(position_id="BTC/USD:LONG"))


@pytest.mark.parametrize(
    "attachment",
    [
        TpSlAttachment(trigger_price=Decimal("31000")),
        TpSlAttachment(trigger_price=Decimal("27000"), limit_price=Decimal("26900")),
    ],
)
def test_order_level_attachments_are_rejected(attachment: TpSlAttachment) -> None:
    with pytest.raises(UnsupportedOrderTypeError, match="attachments"):
        build(make_order(take_profit=attachment))
    with pytest.raises(UnsupportedOrderTypeError, match="attachments"):
        build(make_order(stop_loss=attachment))


@pytest.mark.parametrize("time_in_force", [TimeInForce.FOK, TimeInForce.DAY, TimeInForce.GTD])
def test_unsupported_time_in_force_is_rejected(time_in_force: TimeInForce) -> None:
    order = make_order(OrderType.LIMIT, time_in_force=time_in_force)
    with pytest.raises(UnsupportedOrderTypeError, match="time_in_force"):
        build(order)


@pytest.mark.parametrize("order_type", [OrderType.MARKET, OrderType.STOP])
def test_market_triggered_orders_reject_non_gtc(order_type: OrderType) -> None:
    order = make_order(order_type, time_in_force=TimeInForce.IOC)
    with pytest.raises(UnsupportedOrderTypeError, match="time_in_force"):
        build(order)


@pytest.mark.parametrize(
    ("exchange_id", "market_type"),
    [
        ("kraken", CcxtMarketType.SWAP),
        ("okx", CcxtMarketType.SPOT),
    ],
)
def test_uncertified_profiles_are_rejected(exchange_id: str, market_type: CcxtMarketType) -> None:
    with pytest.raises(UnsupportedProfileError):
        build(make_order(), exchange_id=exchange_id, market_type=market_type)


@pytest.mark.parametrize("subtype", [None, "inverse"])
def test_okx_requires_the_linear_subtype(subtype: str | None) -> None:
    with pytest.raises(UnsupportedProfileError, match="OKX linear swaps"):
        build_okx(make_order(OrderType.MARKET), subtype=subtype)


# ---------------------------------------------------------------------------
# OKX request mapping
# ---------------------------------------------------------------------------


def test_okx_market_order_sends_the_regular_client_id() -> None:
    request = build_okx(make_order(OrderType.MARKET, side=OrderSide.SELL))

    assert request.order_type == "market"
    assert request.side == "sell"
    assert request.price is None
    assert request.params == {"clientOrderId": OKX_CLIENT_ORDER_ID}


def test_okx_limit_order_carries_price_and_client_id() -> None:
    request = build_okx(make_order(OrderType.LIMIT))

    assert request.order_type == "limit"
    assert request.price == "30000.1"
    assert request.params == {"clientOrderId": OKX_CLIENT_ORDER_ID}


@pytest.mark.parametrize("time_in_force", [TimeInForce.IOC, TimeInForce.FOK])
def test_okx_limit_carries_non_gtc_time_in_force(time_in_force: TimeInForce) -> None:
    request = build_okx(make_order(OrderType.LIMIT, time_in_force=time_in_force))

    assert request.params["timeInForce"] == time_in_force.value


def test_okx_trigger_market_uses_the_algo_namespace() -> None:
    request = build_okx(make_order(OrderType.STOP, side=OrderSide.SELL))

    assert request.order_type == "market"
    assert request.price is None
    assert request.params == {
        "algoClOrdId": OKX_CLIENT_ORDER_ID,
        "triggerPrice": "29000.0",
    }


def test_okx_trigger_limit_uses_the_algo_namespace_and_price() -> None:
    request = build_okx(make_order(OrderType.STOP_LIMIT))

    assert request.order_type == "limit"
    assert request.price == "30000.1"
    assert request.params == {
        "algoClOrdId": OKX_CLIENT_ORDER_ID,
        "triggerPrice": "29000.0",
    }


def test_okx_reduce_only_is_forwarded() -> None:
    request = build_okx(make_order(OrderType.LIMIT, reduce_only=True))

    assert request.params["reduceOnly"] is True


def test_okx_position_id_is_rejected() -> None:
    with pytest.raises(UnsupportedOrderTypeError, match="position_id"):
        build_okx(make_order(position_id="BTC/USD:USD:LONG"))


@pytest.mark.parametrize(
    "attachment",
    [
        TpSlAttachment(trigger_price=Decimal("31000")),
        TpSlAttachment(trigger_price=Decimal("27000"), limit_price=Decimal("26900")),
    ],
)
def test_okx_order_level_attachments_are_rejected(attachment: TpSlAttachment) -> None:
    with pytest.raises(UnsupportedOrderTypeError, match="attachments"):
        build_okx(make_order(take_profit=attachment))
    with pytest.raises(UnsupportedOrderTypeError, match="attachments"):
        build_okx(make_order(stop_loss=attachment))


@pytest.mark.parametrize(
    ("order_type", "time_in_force"),
    [
        (OrderType.LIMIT, TimeInForce.DAY),
        (OrderType.LIMIT, TimeInForce.GTD),
        (OrderType.STOP, TimeInForce.IOC),
        (OrderType.STOP_LIMIT, TimeInForce.FOK),
    ],
)
def test_okx_unsupported_time_in_force_is_rejected(
    order_type: OrderType, time_in_force: TimeInForce
) -> None:
    with pytest.raises(UnsupportedOrderTypeError, match="time_in_force"):
        build_okx(make_order(order_type, time_in_force=time_in_force))


# ---------------------------------------------------------------------------
# Response mapping
# ---------------------------------------------------------------------------


def test_minimal_create_response_is_pending() -> None:
    result = parse_order_result(
        {"id": "OXM2QD-EALR2-YBAVEU"},
        client_order_id=CLIENT_ORDER_ID,
        fallback_time=FALLBACK_TIME,
    )

    assert result.platform_order_id == "OXM2QD-EALR2-YBAVEU"
    assert result.status is OrderStatus.PENDING
    assert result.filled_quantity == Decimal(0)
    assert result.average_fill_price is None
    assert result.created_at == FALLBACK_TIME
    assert result.updated_at == FALLBACK_TIME


def test_raw_partially_filled_status_wins_over_unified_open() -> None:
    result = parse_order_result(
        {
            "id": "ORDER",
            "status": "open",
            "info": {"status": "partially_filled"},
            "filled": "0.25",
            "average": "30000.5",
        },
        client_order_id=CLIENT_ORDER_ID,
        fallback_time=FALLBACK_TIME,
    )

    assert result.status is OrderStatus.PARTIALLY_FILLED
    assert result.filled_quantity == Decimal("0.25")
    assert result.average_fill_price == Decimal("30000.5")


def test_closed_status_is_filled() -> None:
    result = parse_order_result(
        {"id": "ORDER", "status": "closed", "filled": "0.5", "average": "30000"},
        client_order_id=CLIENT_ORDER_ID,
        fallback_time=FALLBACK_TIME,
    )

    assert result.status is OrderStatus.FILLED


def test_average_is_derived_from_cost_when_missing() -> None:
    result = parse_order_result(
        {"id": "ORDER", "status": "closed", "filled": "2", "cost": "100"},
        client_order_id=CLIENT_ORDER_ID,
        fallback_time=FALLBACK_TIME,
    )

    assert result.average_fill_price == Decimal("50")


def test_filled_order_without_price_evidence_is_rejected() -> None:
    with pytest.raises(PlatformError, match="average fill price"):
        parse_order_result(
            {"id": "ORDER", "status": "closed", "filled": "2"},
            client_order_id=CLIENT_ORDER_ID,
            fallback_time=FALLBACK_TIME,
        )


def test_unknown_status_is_rejected() -> None:
    with pytest.raises(PlatformError, match="Unknown"):
        map_order_status({"status": "mystery"})


def test_non_string_status_is_rejected() -> None:
    with pytest.raises(PlatformError):
        map_order_status({"status": 7})


def test_timestamps_are_parsed_from_milliseconds() -> None:
    created_ms = int(datetime(2026, 12, 2, 10, 30, tzinfo=UTC).timestamp() * 1000)
    updated_ms = created_ms + 5000

    result = parse_order_result(
        {
            "id": "ORDER",
            "status": "open",
            "timestamp": created_ms,
            "lastUpdateTimestamp": updated_ms,
        },
        client_order_id=CLIENT_ORDER_ID,
        fallback_time=FALLBACK_TIME,
    )

    assert result.created_at == datetime(2026, 12, 2, 10, 30, tzinfo=UTC)
    assert result.updated_at == datetime(2026, 12, 2, 10, 30, 5, tzinfo=UTC)


def test_missing_id_is_rejected() -> None:
    with pytest.raises(PlatformError, match="id"):
        parse_order_result(
            {"status": "open"},
            client_order_id=CLIENT_ORDER_ID,
            fallback_time=FALLBACK_TIME,
        )


def test_negative_filled_quantity_is_rejected() -> None:
    with pytest.raises(PlatformError, match="filled"):
        parse_order_result(
            {"id": "ORDER", "status": "open", "filled": "-1"},
            client_order_id=CLIENT_ORDER_ID,
            fallback_time=FALLBACK_TIME,
        )


def test_naive_fallback_time_is_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_order_result(
            {"id": "ORDER"},
            client_order_id=CLIENT_ORDER_ID,
            fallback_time=datetime(2026, 12, 2, 12, 0),
        )


# ---------------------------------------------------------------------------
# OKX response mapping
# ---------------------------------------------------------------------------


def test_okx_rejection_surfaces_the_venue_message() -> None:
    with pytest.raises(InvalidOrderError, match="51008"):
        parse_order_result(
            {"id": "", "info": {"sCode": "51008", "sMsg": "Insufficient balance"}},
            client_order_id=CLIENT_ORDER_ID,
            fallback_time=FALLBACK_TIME,
            exchange_id="okx",
        )


def test_okx_success_code_is_accepted() -> None:
    result = parse_order_result(
        {"id": "ALGO-1", "info": {"sCode": "0", "state": "live"}},
        client_order_id=CLIENT_ORDER_ID,
        fallback_time=FALLBACK_TIME,
        exchange_id="okx",
    )

    assert result.platform_order_id == "ALGO-1"
    assert result.status is OrderStatus.OPEN


def test_okx_raw_state_wins_over_the_unified_status() -> None:
    result = parse_order_result(
        {
            "id": "ORDER",
            "status": "open",
            "info": {"state": "partially_filled"},
            "filled": "0.25",
            "average": "30000.5",
        },
        client_order_id=CLIENT_ORDER_ID,
        fallback_time=FALLBACK_TIME,
        exchange_id="okx",
    )

    assert result.status is OrderStatus.PARTIALLY_FILLED


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ("live", OrderStatus.OPEN),
        ("partially_effective", OrderStatus.PARTIALLY_FILLED),
        ("effective", OrderStatus.FILLED),
        ("canceled", OrderStatus.CANCELLED),
        ("mmp_canceled", OrderStatus.CANCELLED),
        ("order_failed", OrderStatus.REJECTED),
    ],
)
def test_okx_states_are_mapped(state: str, expected: OrderStatus) -> None:
    assert map_order_status({"info": {"state": state}}, exchange_id="okx") is expected


def test_okx_missing_state_falls_back_to_the_unified_status() -> None:
    assert (
        map_order_status({"status": "closed", "info": {}}, exchange_id="okx") is OrderStatus.FILLED
    )


def test_okx_unknown_state_is_rejected() -> None:
    with pytest.raises(PlatformError, match="OKX order status"):
        map_order_status({"info": {"state": "mystery"}}, exchange_id="okx")


# ---------------------------------------------------------------------------
# Bitget client order IDs
# ---------------------------------------------------------------------------

BITGET_CLIENT_ORDER_ID = CLIENT_ORDER_ID.replace("-", "")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (CLIENT_ORDER_ID, BITGET_CLIENT_ORDER_ID),
        (CLIENT_ORDER_ID.upper(), BITGET_CLIENT_ORDER_ID),
        ("DA8E4AD59B78481C93E589746B0CF91F", "da8e4ad59b78481c93e589746b0cf91f"),
    ],
)
def test_accepted_bitget_client_order_ids(raw: str, expected: str) -> None:
    assert to_bitget_client_order_id(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "arb-20240509-001",
        "A" * 31,
        "A" * 33,
        "has space",
        "café-orders",
    ],
)
def test_rejected_bitget_client_order_ids(raw: str) -> None:
    with pytest.raises(InvalidOrderError, match="never truncates"):
        to_bitget_client_order_id(raw)


def test_bitget_client_order_id_round_trips_to_the_dashed_uuid() -> None:
    venue_id = to_bitget_client_order_id(CLIENT_ORDER_ID)

    assert from_bitget_client_order_id(venue_id) == CLIENT_ORDER_ID


def test_from_bitget_client_order_id_leaves_non_hex_verbatim() -> None:
    assert from_bitget_client_order_id("not-a-uuid") == "not-a-uuid"


def test_venue_client_order_id_dispatches_bitget() -> None:
    assert to_venue_client_order_id("bitget", CLIENT_ORDER_ID) == BITGET_CLIENT_ORDER_ID


def test_bitget_entry_reads_the_unified_client_id_first() -> None:
    entry = {"clientOrderId": BITGET_CLIENT_ORDER_ID, "info": {"clientOid": "A" * 32}}

    assert entry_client_order_id(entry, exchange_id="bitget") == CLIENT_ORDER_ID


def test_bitget_entry_falls_back_to_the_raw_client_oid() -> None:
    entry = {"info": {"clientOid": BITGET_CLIENT_ORDER_ID}}

    assert entry_client_order_id(entry, exchange_id="bitget") == CLIENT_ORDER_ID


def test_bitget_entry_without_any_client_id_is_none() -> None:
    assert entry_client_order_id({"info": {}}, exchange_id="bitget") is None


def test_bitget_ids_compare_across_dashed_and_plain_shapes() -> None:
    assert is_same_client_order_id(BITGET_CLIENT_ORDER_ID, CLIENT_ORDER_ID, exchange_id="bitget")
    assert is_same_client_order_id(CLIENT_ORDER_ID, CLIENT_ORDER_ID, exchange_id="bitget")
    assert not is_same_client_order_id("A" * 32, CLIENT_ORDER_ID, exchange_id="bitget")
    assert not is_same_client_order_id(None, CLIENT_ORDER_ID, exchange_id="bitget")


# ---------------------------------------------------------------------------
# Bitget request mapping
# ---------------------------------------------------------------------------


def build_bitget(order: UnifiedOrder, **overrides: object):
    arguments: dict[str, object] = {
        "exchange_id": "bitget",
        "market_type": CcxtMarketType.SWAP,
        "subtype": "linear",
        "symbol": "BTC/USDT:USDT",
        "amount": "0.5",
        "price": "30000.1",
        "stop_price": "29000.0",
    }
    arguments.update(overrides)
    return build_order_request(order, **arguments)  # type: ignore[arg-type]


def test_bitget_market_order_sends_the_client_id() -> None:
    request = build_bitget(make_order(OrderType.MARKET, side=OrderSide.SELL))

    assert request.order_type == "market"
    assert request.side == "sell"
    assert request.price is None
    assert request.params == {"clientOrderId": BITGET_CLIENT_ORDER_ID}


def test_bitget_limit_order_carries_price_and_client_id() -> None:
    request = build_bitget(make_order(OrderType.LIMIT))

    assert request.order_type == "limit"
    assert request.price == "30000.1"
    assert request.params == {"clientOrderId": BITGET_CLIENT_ORDER_ID}


@pytest.mark.parametrize("time_in_force", [TimeInForce.IOC, TimeInForce.FOK])
def test_bitget_limit_carries_non_gtc_time_in_force(time_in_force: TimeInForce) -> None:
    request = build_bitget(make_order(OrderType.LIMIT, time_in_force=time_in_force))

    assert request.params["timeInForce"] == time_in_force.value


def test_bitget_trigger_market_uses_the_plan_order_namespace() -> None:
    request = build_bitget(make_order(OrderType.STOP, side=OrderSide.SELL))

    assert request.order_type == "market"
    assert request.price is None
    assert request.params == {
        "clientOrderId": BITGET_CLIENT_ORDER_ID,
        "triggerPrice": "29000.0",
        "triggerType": "mark_price",
    }


def test_bitget_trigger_limit_carries_price_and_trigger() -> None:
    request = build_bitget(make_order(OrderType.STOP_LIMIT))

    assert request.order_type == "limit"
    assert request.price == "30000.1"
    assert request.params == {
        "clientOrderId": BITGET_CLIENT_ORDER_ID,
        "triggerPrice": "29000.0",
        "triggerType": "mark_price",
    }


def test_bitget_reduce_only_is_forwarded() -> None:
    request = build_bitget(make_order(OrderType.LIMIT, reduce_only=True))

    assert request.params["reduceOnly"] is True


def test_bitget_position_id_is_rejected() -> None:
    with pytest.raises(UnsupportedOrderTypeError, match="position_id"):
        build_bitget(make_order(position_id="BTC/USDT:USDT:LONG"))


@pytest.mark.parametrize(
    "attachment",
    [
        TpSlAttachment(trigger_price=Decimal("31000")),
        TpSlAttachment(trigger_price=Decimal("27000"), limit_price=Decimal("26900")),
    ],
)
def test_bitget_order_level_attachments_are_rejected(attachment: TpSlAttachment) -> None:
    with pytest.raises(UnsupportedOrderTypeError, match="attachments"):
        build_bitget(make_order(take_profit=attachment))
    with pytest.raises(UnsupportedOrderTypeError, match="attachments"):
        build_bitget(make_order(stop_loss=attachment))


@pytest.mark.parametrize(
    ("order_type", "time_in_force"),
    [
        (OrderType.LIMIT, TimeInForce.DAY),
        (OrderType.LIMIT, TimeInForce.GTD),
        (OrderType.STOP, TimeInForce.IOC),
        (OrderType.STOP_LIMIT, TimeInForce.FOK),
    ],
)
def test_bitget_unsupported_time_in_force_is_rejected(
    order_type: OrderType, time_in_force: TimeInForce
) -> None:
    with pytest.raises(UnsupportedOrderTypeError, match="time_in_force"):
        build_bitget(make_order(order_type, time_in_force=time_in_force))


@pytest.mark.parametrize("subtype", [None, "inverse"])
def test_bitget_requires_the_linear_subtype(subtype: str | None) -> None:
    with pytest.raises(UnsupportedProfileError, match="Bitget linear swaps"):
        build_bitget(make_order(OrderType.MARKET), subtype=subtype)


# ---------------------------------------------------------------------------
# Bitget response mapping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw_status", "expected"),
    [
        ("live", OrderStatus.OPEN),
        ("new", OrderStatus.OPEN),
        ("partial_fill", OrderStatus.PARTIALLY_FILLED),
        ("filled", OrderStatus.FILLED),
        ("cancel", OrderStatus.CANCELLED),
        ("fail_trigger", OrderStatus.REJECTED),
    ],
)
def test_bitget_raw_statuses_are_mapped(raw_status: str, expected: OrderStatus) -> None:
    assert map_order_status({"info": {"status": raw_status}}, exchange_id="bitget") is expected


@pytest.mark.parametrize(
    ("plan_status", "expected"),
    [
        ("not_trigger", OrderStatus.OPEN),
        ("live", OrderStatus.OPEN),
        ("triggered", OrderStatus.FILLED),
        ("executed", OrderStatus.FILLED),
        ("fail_trigger", OrderStatus.REJECTED),
        ("cancel", OrderStatus.CANCELLED),
    ],
)
def test_bitget_plan_statuses_are_mapped(plan_status: str, expected: OrderStatus) -> None:
    assert map_order_status({"info": {"planStatus": plan_status}}, exchange_id="bitget") is expected


def test_bitget_raw_status_wins_over_the_unified_status() -> None:
    result = parse_order_result(
        {
            "id": "ORDER",
            "status": "open",
            "info": {"status": "partial_fill"},
            "filled": "0.25",
            "average": "30000.5",
        },
        client_order_id=CLIENT_ORDER_ID,
        fallback_time=FALLBACK_TIME,
        exchange_id="bitget",
    )

    assert result.status is OrderStatus.PARTIALLY_FILLED


def test_bitget_missing_raw_status_falls_back_to_the_unified_status() -> None:
    assert (
        map_order_status({"status": "closed", "info": {}}, exchange_id="bitget")
        is OrderStatus.FILLED
    )


def test_bitget_unknown_status_is_rejected() -> None:
    with pytest.raises(PlatformError, match="Bitget order status"):
        map_order_status({"info": {"status": "mystery"}}, exchange_id="bitget")
