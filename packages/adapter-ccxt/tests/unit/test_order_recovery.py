"""Order placement, lookup, cancel, modify, and recovery against a fake venue."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest
from ccxt.base import errors as ccxt_errors

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.errors import (
    InvalidOrderError,
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
    RateLimitError,
    UnsupportedOrderTypeError,
)
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    OrderModification,
    OrderRecoveryContext,
    OrderResolutionKind,
    OrderResult,
    OrderSubmissionIntent,
    OrderSubmissionState,
    UnifiedOrder,
)

CLIENT_ORDER_ID = "6d1b345e-2821-40e2-ad83-4ecb18a06876"
PLATFORM_ORDER_ID = "O45M52-BFD5S-YXKQOU"
SUBMITTED_AT = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)

BTC_USD = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
)

KRAKEN_SPOT: dict[str, Any] = {
    "id": "XXBTZUSD",
    "symbol": "BTC/USD",
    "base": "BTC",
    "quote": "USD",
    "settle": None,
    "type": "spot",
    "spot": True,
    "swap": False,
    "future": False,
    "active": True,
    "contract": False,
    "contractSize": None,
    "linear": None,
    "inverse": None,
    "expiry": None,
    "precision": {"amount": 1e-08, "price": 0.1},
    "limits": {
        "leverage": {"min": 1.0, "max": 10.0},
        "amount": {"min": 6e-05, "max": None},
        "price": {"min": None, "max": None},
        "cost": {"min": 0.5, "max": None},
    },
}


def order_entry(
    status: str = "open",
    *,
    platform_id: str = PLATFORM_ORDER_ID,
    client_order_id: str = CLIENT_ORDER_ID,
    ordertype: str = "limit",
    side: str = "buy",
    order_type: str = "limit",
    filled: str = "0",
    average: str | None = None,
) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": platform_id,
        "clientOrderId": client_order_id,
        "status": status,
        "symbol": "BTC/USD",
        "type": order_type,
        "side": side,
        "filled": filled,
        "info": {"status": status, "descr": {"ordertype": ordertype}},
    }
    if average is not None:
        entry["average"] = average
    return entry


class FakeOrderExchange:
    """A scripted ccxt.async_support exchange for order lifecycle tests."""

    urls: ClassVar[dict[str, Any]] = {
        "api": "https://api.example",
        "test": "https://test.example",
    }
    rateLimit = 1000

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {"BTC/USD": dict(KRAKEN_SPOT)}
        self.precisionMode = 4
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.precision_calls: list[tuple[str, str, str]] = []

        self.create_order_response: Mapping[str, Any] = {"id": PLATFORM_ORDER_ID}
        self.create_order_error: BaseException | None = None
        self.amount_override: str | None = None
        self.price_override: str | None = None

        self.fetch_order_entries: dict[str, Mapping[str, Any]] = {}
        self.fetch_order_error: BaseException | None = None
        self.open_orders: list[Mapping[str, Any]] = []
        self.closed_orders: list[Mapping[str, Any]] = []
        self.open_orders_error: BaseException | None = None
        self.closed_orders_error: BaseException | None = None
        self.cancel_error: BaseException | None = None
        self.edit_error: BaseException | None = None
        self.edit_response: Mapping[str, Any] = {"id": "AMENDED"}

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", ()))

    async def close(self) -> None:
        self.calls.append(("close", ()))

    def amount_to_precision(self, symbol: str, amount: str) -> str:
        self.precision_calls.append(("amount", symbol, amount))
        return self.amount_override if self.amount_override is not None else amount

    def price_to_precision(self, symbol: str, price: str) -> str:
        self.precision_calls.append(("price", symbol, price))
        return self.price_override if self.price_override is not None else price

    async def create_order(self, *arguments: Any) -> Any:
        self.calls.append(("create_order", arguments))
        if self.create_order_error is not None:
            raise self.create_order_error
        return dict(self.create_order_response)

    async def fetch_order(self, *arguments: Any) -> Any:
        self.calls.append(("fetch_order", arguments))
        if self.fetch_order_error is not None:
            raise self.fetch_order_error
        platform_id = arguments[0]
        entry = self.fetch_order_entries.get(platform_id)
        if entry is None:
            raise ccxt_errors.OrderNotFound(f"no order {platform_id}")
        return dict(entry)

    async def fetch_open_orders(self, *arguments: Any) -> Any:
        self.calls.append(("fetch_open_orders", arguments))
        if self.open_orders_error is not None:
            raise self.open_orders_error
        return [dict(entry) for entry in self.open_orders]

    async def fetch_closed_orders(self, *arguments: Any) -> Any:
        self.calls.append(("fetch_closed_orders", arguments))
        if self.closed_orders_error is not None:
            raise self.closed_orders_error
        return [dict(entry) for entry in self.closed_orders]

    async def cancel_order(self, *arguments: Any) -> Any:
        self.calls.append(("cancel_order", arguments))
        if self.cancel_error is not None:
            raise self.cancel_error
        return {"id": None, "info": {"result": {"count": "1"}}}

    async def edit_order(self, *arguments: Any) -> Any:
        self.calls.append(("edit_order", arguments))
        if self.edit_error is not None:
            raise self.edit_error
        return dict(self.edit_response)


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeOrderExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeOrderExchange:
        instance = FakeOrderExchange(parameters)
        self.instances.append(instance)
        return instance


TEST_REGISTRY = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=ExchangeProfileKey("kraken", CcxtMarketType.SPOT),
            status=CertificationStatus.MOCK_TESTED,
        ),
    )
)


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "kraken", recording)
    return recording


async def connected_adapter(factory: RecordingFactory) -> tuple[CcxtAdapter, FakeOrderExchange]:
    adapter = CcxtAdapter(CcxtConfig("kraken"), profile_registry=TEST_REGISTRY)
    await adapter.connect()
    return adapter, factory.instances[0]


def make_order(
    order_type: OrderType = OrderType.LIMIT,
    *,
    time_in_force: TimeInForce = TimeInForce.GTC,
    side: OrderSide = OrderSide.BUY,
    price: Decimal | None = Decimal("30000.1"),
    stop_price: Decimal | None = None,
) -> UnifiedOrder:
    if order_type is OrderType.MARKET:
        price = None
    if order_type is OrderType.STOP:
        stop_price = Decimal("29000")
    if order_type is OrderType.STOP_LIMIT:
        price = price or Decimal("28900")
        stop_price = Decimal("29000")
    return UnifiedOrder(
        instrument=BTC_USD,
        order_type=order_type,
        side=side,
        quantity=Decimal("0.5"),
        time_in_force=time_in_force,
        client_order_id=CLIENT_ORDER_ID,
        price=price,
        stop_price=stop_price,
    )


def recovery_context(
    *,
    platform_order_id: str | None = None,
    submitted_at: datetime = SUBMITTED_AT,
) -> OrderRecoveryContext:
    intent = OrderSubmissionIntent(
        client_order_id=CLIENT_ORDER_ID,
        correlation_id="correlation",
        instrument=BTC_USD,
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        quantity=Decimal("0.5"),
        time_in_force=TimeInForce.GTC,
        price=Decimal("30000.1"),
        stop_price=None,
        reduce_only=False,
        client_tag=None,
        take_profit=None,
        stop_loss=None,
        expire_at=None,
        state=OrderSubmissionState.DISPATCHED,
        submitted_at=submitted_at,
        updated_at=submitted_at,
        platform_order_id=platform_order_id,
    )
    return OrderRecoveryContext(intent=intent)


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


async def test_place_market_order_sends_client_id_and_formatted_amount(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.create_order_response = {"id": PLATFORM_ORDER_ID}

    result = await adapter.place_order(make_order(OrderType.MARKET, side=OrderSide.SELL))

    assert result.client_order_id == CLIENT_ORDER_ID
    assert result.platform_order_id == PLATFORM_ORDER_ID
    assert result.status is OrderStatus.PENDING
    method, arguments = exchange.calls[-1]
    assert method == "create_order"
    symbol, order_type, side, amount, price, params = arguments
    assert (symbol, order_type, side, amount, price) == (
        "BTC/USD",
        "market",
        "sell",
        "0.5",
        None,
    )
    assert params == {"clientOrderId": CLIENT_ORDER_ID}
    assert ("amount", "BTC/USD", "0.5") in exchange.precision_calls


async def test_place_stop_limit_order_uses_conditional_namespace(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected_adapter(factory)

    await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = exchange.calls[-1]
    (_, order_type, _, _, price, params) = arguments
    assert order_type == "limit"
    assert price == "30000.1"
    assert params["stopLossPrice"] == "29000"
    assert params["clientOrderId"] == CLIENT_ORDER_ID


async def test_vendor_rejection_is_translated(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.create_order_error = ccxt_errors.InvalidOrder("EOrder:Insufficient balance")

    with pytest.raises(InvalidOrderError):
        await adapter.place_order(make_order(OrderType.MARKET))


async def test_rate_limit_rejection_starts_cooldown(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.create_order_error = ccxt_errors.RateLimitExceeded("EAPI:Rate limit exceeded")

    with pytest.raises(RateLimitError):
        await adapter.place_order(make_order(OrderType.MARKET))

    limits = await adapter.get_rate_limits()
    assert limits.remaining == 0


async def test_quantity_rounding_to_zero_is_rejected_before_submission(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.amount_override = "0"

    with pytest.raises(InvalidOrderError, match="rounds to zero"):
        await adapter.place_order(make_order(OrderType.MARKET))

    assert all(method != "create_order" for method, _ in exchange.calls)


async def test_order_placement_requires_connection(factory: RecordingFactory) -> None:
    adapter = CcxtAdapter(CcxtConfig("kraken"), profile_registry=TEST_REGISTRY)

    with pytest.raises(PlatformConnectionError):
        await adapter.place_order(make_order(OrderType.MARKET))


# ---------------------------------------------------------------------------
# Lookup and recovery
# ---------------------------------------------------------------------------


async def test_lookup_returns_none_when_absent(factory: RecordingFactory) -> None:
    adapter, _ = await connected_adapter(factory)

    assert await adapter.get_order_by_client_id(CLIENT_ORDER_ID) is None


async def test_lookup_finds_an_open_order(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.open_orders = [order_entry("open")]

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.status is OrderStatus.OPEN
    assert result.platform_order_id == PLATFORM_ORDER_ID


async def test_lookup_rejects_ambiguous_matches(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.open_orders = [
        order_entry("open", platform_id="ONE"),
        order_entry("open", platform_id="TWO"),
    ]

    with pytest.raises(PlatformError, match="multiple"):
        await adapter.get_order_by_client_id(CLIENT_ORDER_ID)


async def test_recovery_uses_known_platform_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.fetch_order_entries[PLATFORM_ORDER_ID] = order_entry(
        "closed", filled="0.5", average="30000"
    )

    resolution = await adapter.recover_order(recovery_context(platform_order_id=PLATFORM_ORDER_ID))

    assert resolution.kind is OrderResolutionKind.FOUND
    assert resolution.result is not None
    assert resolution.result.status is OrderStatus.FILLED
    assert exchange.calls[-1][0] == "fetch_order"


async def test_recovery_mismatched_client_id_is_indeterminate(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.fetch_order_entries[PLATFORM_ORDER_ID] = order_entry(
        "open", client_order_id="different-free-text"
    )

    resolution = await adapter.recover_order(recovery_context(platform_order_id=PLATFORM_ORDER_ID))

    assert resolution.kind is OrderResolutionKind.INDETERMINATE


async def test_recovery_falls_back_to_closed_history(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.closed_orders = [order_entry("canceled", filled="0", average=None)]

    resolution = await adapter.recover_order(recovery_context())

    assert resolution.kind is OrderResolutionKind.FOUND
    assert resolution.result is not None
    assert resolution.result.status is OrderStatus.CANCELLED
    assert [name for name, _ in exchange.calls[-2:]] == [
        "fetch_open_orders",
        "fetch_closed_orders",
    ]


async def test_recovery_reports_authoritative_absence(factory: RecordingFactory) -> None:
    adapter, _ = await connected_adapter(factory)

    resolution = await adapter.recover_order(recovery_context())

    assert resolution.kind is OrderResolutionKind.ABSENT


async def test_recovery_transport_failure_is_not_absence(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.open_orders_error = ccxt_errors.RequestTimeout("timed out")

    with pytest.raises(PlatformConnectionError):
        await adapter.recover_order(recovery_context())


# ---------------------------------------------------------------------------
# Cancel and modify
# ---------------------------------------------------------------------------


async def test_cancel_targets_one_order_by_client_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.closed_orders = [order_entry("canceled", filled="0")]

    result = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert result.status is OrderStatus.CANCELLED
    cancel_calls = [args for name, args in exchange.calls if name == "cancel_order"]
    assert len(cancel_calls) == 1
    venue_id, symbol, params = cancel_calls[0]
    assert venue_id == CLIENT_ORDER_ID
    assert symbol is None
    assert params == {"clientOrderId": CLIENT_ORDER_ID}


async def test_cancel_unknown_order_is_translated(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.cancel_error = ccxt_errors.OrderNotFound("Unknown order")

    with pytest.raises(OrderNotFoundError):
        await adapter.cancel_order(CLIENT_ORDER_ID)


async def test_cancel_that_cannot_be_requeried_raises(factory: RecordingFactory) -> None:
    adapter, _ = await connected_adapter(factory)

    with pytest.raises(OrderNotFoundError, match="could not be re-queried"):
        await adapter.cancel_order(CLIENT_ORDER_ID)


async def test_modify_amends_price_and_quantity(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.open_orders = [order_entry("open")]
    exchange.fetch_order_entries[PLATFORM_ORDER_ID] = order_entry("open", platform_id="AMENDED")

    result = await adapter.modify_order(
        OrderModification(
            client_order_id=CLIENT_ORDER_ID,
            price=Decimal("31000.2"),
            quantity=Decimal("0.4"),
        )
    )

    assert isinstance(result, OrderResult)
    edit_calls = [args for name, args in exchange.calls if name == "edit_order"]
    assert len(edit_calls) == 1
    platform_id, symbol, order_type, side, amount, price, params = edit_calls[0]
    assert (platform_id, symbol, order_type, side) == (
        PLATFORM_ORDER_ID,
        "BTC/USD",
        "limit",
        "buy",
    )
    assert (amount, price) == ("0.4", "31000.2")
    assert params == {"clientOrderId": CLIENT_ORDER_ID}


async def test_modify_rejects_stop_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)

    with pytest.raises(UnsupportedOrderTypeError):
        await adapter.modify_order(
            OrderModification(client_order_id=CLIENT_ORDER_ID, stop_price=Decimal("29000"))
        )

    assert all(name != "edit_order" for name, _ in exchange.calls)


async def test_modify_rejects_conditional_orders(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.open_orders = [order_entry("open", ordertype="stop-loss-limit")]

    with pytest.raises(UnsupportedOrderTypeError, match="plain limit"):
        await adapter.modify_order(
            OrderModification(client_order_id=CLIENT_ORDER_ID, price=Decimal("31000"))
        )


async def test_modify_rejects_filled_exposure(factory: RecordingFactory) -> None:
    adapter, exchange = await connected_adapter(factory)
    exchange.open_orders = [order_entry("open", filled="0.1", average="30000")]

    with pytest.raises(UnsupportedOrderTypeError, match="unfilled"):
        await adapter.modify_order(
            OrderModification(client_order_id=CLIENT_ORDER_ID, price=Decimal("31000"))
        )


async def test_modify_unknown_order_raises(factory: RecordingFactory) -> None:
    adapter, _ = await connected_adapter(factory)

    with pytest.raises(OrderNotFoundError):
        await adapter.modify_order(
            OrderModification(client_order_id=CLIENT_ORDER_ID, price=Decimal("31000"))
        )
