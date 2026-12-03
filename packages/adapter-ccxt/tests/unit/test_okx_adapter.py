"""OKX linear swap adapter wiring against a scripted demo venue.

The fake reproduces the shape the adapter depends on: regular and trigger
orders arrive from different endpoints, the algo client id lives in the raw
payload, a fired trigger files its fill under a child order, and open orders
page backward with an ``after`` order id cursor.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import ccxt.async_support as ccxt_async
import pytest
from ccxt.base import errors as ccxt_errors

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.ccxt.reconciliation import PAGE_SIZE
from unified_trading_execution.errors import (
    InvalidOrderError,
    PlatformConnectionError,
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
    OrderSubmissionIntent,
    OrderSubmissionState,
    UnifiedOrder,
)

CLIENT_ORDER_ID = "6d1b345e-2821-40e2-ad83-4ecb18a06876"
OKX_CLIENT_ORDER_ID = CLIENT_ORDER_ID.replace("-", "")
ALGO_ORDER_ID = "ALGO-1"

BTC_USD_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.FUTURES,
    currency="USD",
    multiplier=1,
    platform_symbol="BTC/USD:USD",
)

OKX_MARKET: dict[str, Any] = {
    "id": "BTC-USD-SWAP",
    "symbol": "BTC/USD:USD",
    "base": "BTC",
    "quote": "USD",
    "settle": "USD",
    "type": "swap",
    "spot": False,
    "swap": True,
    "future": False,
    "active": True,
    "contract": True,
    "contractSize": 1,
    "linear": True,
    "inverse": False,
    "expiry": None,
    "precision": {"amount": 0.001, "price": 0.5},
    "limits": {"amount": {"min": 0.001, "max": None}, "price": {"min": None, "max": None}},
}


def okx_entry(
    *,
    platform_id: str,
    client_id: str | None,
    trigger: bool = False,
    state: str = "live",
    **overrides: object,
) -> dict[str, Any]:
    info: dict[str, object] = {"state": state, "ordType": "trigger" if trigger else "limit"}
    if trigger:
        info["algoClOrdId"] = client_id
        info["triggerPx"] = "29000"
    else:
        info["clOrdId"] = client_id
    entry: dict[str, Any] = {
        "id": platform_id,
        "clientOrderId": None,
        "status": "open",
        "symbol": "BTC/USD:USD",
        "type": "limit",
        "side": "buy",
        "price": "30000.1" if not trigger else "-1",
        "amount": "0.5",
        "filled": "0",
        "timestamp": int(datetime.now(UTC).timestamp() * 1000),
        "info": info,
        "_trigger": trigger,
    }
    entry.update(overrides)
    return entry


def public(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in entry.items() if key != "_trigger"}


class FakeOkxExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {"BTC/USD:USD": dict(OKX_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.create_response: Mapping[str, Any] = {
            "id": ALGO_ORDER_ID,
            "info": {"sCode": "0", "state": "live"},
        }
        self.order_by_client_id: dict[str, dict[str, Any]] = {}
        self.open_entries: list[dict[str, Any]] = []
        self.closed_entries: list[dict[str, Any]] = []
        self.canceled_entries: list[dict[str, Any]] = []
        self.trades: list[Mapping[str, Any]] = []
        self.open_error: BaseException | None = None
        self.closed_error: BaseException | None = None
        self.canceled_error: BaseException | None = None

    def set_sandbox_mode(self, enabled: bool) -> None:
        self.calls.append(("sandbox", enabled))

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", None))

    async def close(self) -> None:
        self.calls.append(("close", None))

    def amount_to_precision(self, symbol: str, amount: str) -> str:
        return amount

    def price_to_precision(self, symbol: str, price: str) -> str:
        return price

    async def create_order(self, *arguments: Any) -> Any:
        self.calls.append(("create_order", arguments))
        return dict(self.create_response)

    async def fetch_order(self, order_id: str, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_order", (order_id, symbol, params)))
        entry = self.order_by_client_id.get(order_id)
        if entry is None:
            raise ccxt_errors.OrderNotFound(order_id)
        return dict(entry)

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        params = params or {}
        self.calls.append(("fetch_open_orders", dict(params)))
        if self.open_error is not None:
            raise self.open_error
        return self._page(self.open_entries, params, limit)

    async def fetch_closed_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        params = params or {}
        self.calls.append(("fetch_closed_orders", dict(params)))
        if self.closed_error is not None:
            raise self.closed_error
        return [public(entry) for entry in self._select(self.closed_entries, params)]

    async def fetch_canceled_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        params = params or {}
        self.calls.append(("fetch_canceled_orders", dict(params)))
        if self.canceled_error is not None:
            raise self.canceled_error
        return [public(entry) for entry in self._select(self.canceled_entries, params)]

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", params))
        return [dict(trade) for trade in self.trades]

    async def fetch_positions(self, symbols: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_positions", params))
        return []

    async def cancel_order(self, order_id: str, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("cancel_order", (order_id, symbol, params)))
        entry = self.order_by_client_id.get(order_id)
        if entry is not None:
            entry["info"] = {**entry.get("info", {}), "state": "canceled"}
        return {"id": order_id}

    @staticmethod
    def _select(entries: list[dict[str, Any]], params: Mapping[str, Any]) -> list[dict[str, Any]]:
        trigger = bool(params.get("trigger"))
        return [entry for entry in entries if bool(entry.get("_trigger")) == trigger]

    def _page(
        self,
        entries: list[dict[str, Any]],
        params: Mapping[str, Any],
        limit: Any,
    ) -> list[dict[str, Any]]:
        selected = self._select(entries, params)
        after = params.get("after")
        if after is not None:
            index = next((i for i, entry in enumerate(selected) if entry.get("id") == after), None)
            if index is None:
                return []
            selected = selected[index + 1 :]
        size = limit if isinstance(limit, int) else len(selected)
        return [public(entry) for entry in selected[:size]]


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeOkxExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeOkxExchange:
        instance = FakeOkxExchange(parameters)
        self.instances.append(instance)
        return instance


TEST_REGISTRY = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO),
            status=CertificationStatus.MOCK_TESTED,
            account_modes=frozenset({"net"}),
        ),
    )
)


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "okx", recording)
    return recording


async def connected(factory: RecordingFactory) -> tuple[CcxtAdapter, FakeOkxExchange]:
    config = CcxtConfig(
        "okx",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.DEMO,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=TEST_REGISTRY)
    await adapter.connect()
    return adapter, factory.instances[0]


def make_order(
    order_type: OrderType = OrderType.LIMIT,
    *,
    time_in_force: TimeInForce = TimeInForce.GTC,
    price: Decimal | None = Decimal("30000.1"),
) -> UnifiedOrder:
    if order_type is OrderType.MARKET:
        price = None
    stop_price = None
    if order_type in (OrderType.STOP, OrderType.STOP_LIMIT):
        stop_price = Decimal("29000")
    if order_type is OrderType.STOP_LIMIT:
        price = price or Decimal("30000.1")
    return UnifiedOrder(
        instrument=BTC_USD_SWAP,
        order_type=order_type,
        side=OrderSide.BUY,
        quantity=Decimal("0.5"),
        time_in_force=time_in_force,
        client_order_id=CLIENT_ORDER_ID,
        price=price,
        stop_price=stop_price,
    )


def recovery_context(*, submitted_at: datetime) -> OrderRecoveryContext:
    intent = OrderSubmissionIntent(
        client_order_id=CLIENT_ORDER_ID,
        correlation_id="correlation",
        instrument=BTC_USD_SWAP,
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
        platform_order_id=None,
    )
    return OrderRecoveryContext(intent=intent)


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


async def test_regular_order_sends_the_okx_client_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.LIMIT))

    _, arguments = exchange.calls[-1]
    symbol, order_type, side, amount, price, params = arguments
    assert (symbol, order_type, side, amount, price) == (
        "BTC/USD:USD",
        "limit",
        "buy",
        "0.5",
        "30000.1",
    )
    assert params == {"clientOrderId": OKX_CLIENT_ORDER_ID}


async def test_trigger_order_uses_the_algo_namespace(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    result = await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = exchange.calls[-1]
    (_, order_type, _, _, price, params) = arguments
    assert (order_type, price) == ("limit", "30000.1")
    assert params == {
        "algoClOrdId": OKX_CLIENT_ORDER_ID,
        "triggerPrice": "29000",
    }
    assert result.platform_order_id == ALGO_ORDER_ID
    assert result.status is OrderStatus.OPEN


async def test_place_records_a_trigger_hint(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP))

    hint = adapter._order_hints[CLIENT_ORDER_ID]
    assert hint.symbol == "BTC/USD:USD"
    assert hint.trigger is True


async def test_vendor_rejection_surfaces_as_invalid_order(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.create_response = {
        "id": "",
        "info": {"sCode": "51008", "sMsg": "Insufficient balance"},
    }

    with pytest.raises(InvalidOrderError, match="51008"):
        await adapter.place_order(make_order(OrderType.MARKET))


async def test_create_response_without_state_is_pending(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    # The OKX create reply carries clOrdId, ordId, sCode, sMsg, and tag but no
    # state, so the immediate status is PENDING by design.
    exchange.create_response = {
        "id": ALGO_ORDER_ID,
        "info": {"sCode": "0", "sMsg": "", "clOrdId": OKX_CLIENT_ORDER_ID},
    }

    result = await adapter.place_order(make_order(OrderType.LIMIT))

    assert result.status is OrderStatus.PENDING
    assert result.platform_order_id == ALGO_ORDER_ID


# ---------------------------------------------------------------------------
# Lookup, cancel, recovery
# ---------------------------------------------------------------------------


async def test_lookup_finds_an_open_regular_order(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.open_entries = [okx_entry(platform_id="REG-1", client_id=OKX_CLIENT_ORDER_ID)]

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.platform_order_id == "REG-1"
    assert result.status is OrderStatus.OPEN
    open_call = next(params for name, params in exchange.calls if name == "fetch_open_orders")
    assert open_call["instType"] == "SWAP"


async def test_lookup_uses_the_hint_before_listing(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))
    exchange.order_by_client_id[OKX_CLIENT_ORDER_ID] = okx_entry(
        platform_id=ALGO_ORDER_ID,
        client_id=OKX_CLIENT_ORDER_ID,
        trigger=True,
    )

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.platform_order_id == ALGO_ORDER_ID
    assert exchange.calls[-1][0] == "fetch_order"
    assert exchange.calls[-1][1][2] == {"clientOrderId": OKX_CLIENT_ORDER_ID, "trigger": True}


async def test_cancel_trigger_passes_the_trigger_flag(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))
    exchange.order_by_client_id[OKX_CLIENT_ORDER_ID] = okx_entry(
        platform_id=ALGO_ORDER_ID,
        client_id=OKX_CLIENT_ORDER_ID,
        trigger=True,
    )

    result = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert result.status is OrderStatus.CANCELLED
    cancel_calls = [args for name, args in exchange.calls if name == "cancel_order"]
    assert cancel_calls == [
        (
            OKX_CLIENT_ORDER_ID,
            "BTC/USD:USD",
            {"clientOrderId": OKX_CLIENT_ORDER_ID, "trigger": True},
        )
    ]
    assert CLIENT_ORDER_ID not in adapter._order_hints


async def test_cancel_regular_omits_the_trigger_flag(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))
    exchange.order_by_client_id[OKX_CLIENT_ORDER_ID] = okx_entry(
        platform_id="REG-1", client_id=OKX_CLIENT_ORDER_ID
    )

    await adapter.cancel_order(CLIENT_ORDER_ID)

    cancel_calls = [args for name, args in exchange.calls if name == "cancel_order"]
    assert cancel_calls == [
        (OKX_CLIENT_ORDER_ID, "BTC/USD:USD", {"clientOrderId": OKX_CLIENT_ORDER_ID})
    ]


async def test_recovery_finds_an_order_in_closed_history(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.closed_entries = [
        okx_entry(
            platform_id="REG-1",
            client_id=OKX_CLIENT_ORDER_ID,
            state="filled",
            filled="0.5",
            average="30000",
        )
    ]

    resolution = await adapter.recover_order(
        recovery_context(submitted_at=datetime.now(UTC) - timedelta(minutes=5))
    )

    assert resolution.kind is OrderResolutionKind.FOUND
    assert resolution.result is not None
    assert resolution.result.status is OrderStatus.FILLED


async def test_recovery_absence_within_the_window_is_authoritative(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    resolution = await adapter.recover_order(
        recovery_context(submitted_at=datetime.now(UTC) - timedelta(minutes=5))
    )

    assert resolution.kind is OrderResolutionKind.ABSENT
    canceled_calls = [params for name, params in exchange.calls if name == "fetch_canceled_orders"]
    assert canceled_calls
    assert all("paginate" not in params for params in canceled_calls)
    closed_calls = [params for name, params in exchange.calls if name == "fetch_closed_orders"]
    assert closed_calls
    assert all(call["maxEntriesPerRequest"] == 100 for call in closed_calls)


async def test_recovery_older_than_the_history_window_is_indeterminate(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    resolution = await adapter.recover_order(
        recovery_context(submitted_at=datetime.now(UTC) - timedelta(days=8))
    )

    assert resolution.kind is OrderResolutionKind.INDETERMINATE


async def test_recovery_transport_failure_is_not_absence(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.open_error = ccxt_errors.RequestTimeout("timed out")

    with pytest.raises(PlatformConnectionError):
        await adapter.recover_order(
            recovery_context(submitted_at=datetime.now(UTC) - timedelta(minutes=5))
        )


# ---------------------------------------------------------------------------
# Reconciliation data
# ---------------------------------------------------------------------------


async def test_open_orders_page_with_the_after_cursor(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.open_entries = [
        okx_entry(platform_id=f"REG-{index}", client_id=None, price="30000")
        for index in range(PAGE_SIZE + 1)
    ]

    orders = await adapter.fetch_open_orders()

    assert len(orders) == PAGE_SIZE + 1
    open_calls = [params for name, params in exchange.calls if name == "fetch_open_orders"]
    assert open_calls[0] == {"instType": "SWAP"}
    assert open_calls[1] == {"instType": "SWAP", "after": f"REG-{PAGE_SIZE - 1}"}
    assert {"instType": "SWAP", "trigger": True} in open_calls


async def test_fills_join_a_fired_trigger_through_the_linked_algo(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.trades = [
        {
            "id": "T-1",
            "symbol": "BTC/USD:USD",
            "order": "CHILD",
            "side": "buy",
            "price": "30000",
            "amount": "0.5",
            "fee": {"cost": "0.1", "currency": "USDT"},
            "timestamp": int(datetime.now(UTC).timestamp() * 1000),
        }
    ]
    parent = okx_entry(
        platform_id=ALGO_ORDER_ID, client_id=OKX_CLIENT_ORDER_ID, trigger=True, state="effective"
    )
    child = {
        "id": "CHILD",
        "clientOrderId": None,
        "status": "closed",
        "symbol": "BTC/USD:USD",
        "type": "limit",
        "side": "buy",
        "price": "30000",
        "amount": "0.5",
        "filled": "0.5",
        "info": {"state": "filled", "linkedAlgoOrd": {"algoId": ALGO_ORDER_ID}},
        "_trigger": False,
    }
    exchange.closed_entries = [child, parent]

    fills = await adapter.fetch_fills()

    assert set(fills) == {CLIENT_ORDER_ID}
    assert fills[CLIENT_ORDER_ID][0].platform_fill_id == "T-1"
    trade_call = next(params for name, params in exchange.calls if name == "fetch_my_trades")
    assert trade_call == {"paginate": True, "maxEntriesPerRequest": 100}


async def test_unjoinable_okx_fill_keeps_a_namespaced_key(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.trades = [
        {
            "id": "T-9",
            "symbol": "BTC/USD:USD",
            "order": "UNKNOWN",
            "side": "buy",
            "price": "30000",
            "amount": "0.5",
            "timestamp": int(datetime.now(UTC).timestamp() * 1000),
        }
    ]

    fills = await adapter.fetch_fills()

    assert set(fills) == {"ccxt-UNKNOWN"}
    assert fills["ccxt-UNKNOWN"][0].platform_fill_id == "T-9"


async def test_positions_request_the_swap_family(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    assert await adapter.fetch_positions() == []
    call = next(params for name, params in exchange.calls if name == "fetch_positions")
    assert call == {"instType": "SWAP"}


async def test_snapshot_requires_the_echoed_client_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.order_by_client_id[OKX_CLIENT_ORDER_ID] = okx_entry(
        platform_id="REG-1", client_id=OKX_CLIENT_ORDER_ID, state="live"
    )
    context = recovery_context(submitted_at=datetime.now(UTC) - timedelta(minutes=5))

    snapshot = await adapter.fetch_platform_order_snapshot(context)

    assert snapshot is not None
    assert snapshot.platform_order_id == "REG-1"
    assert snapshot.platform_client_order_id == CLIENT_ORDER_ID


async def test_snapshot_is_none_when_the_echoed_id_differs(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.order_by_client_id[OKX_CLIENT_ORDER_ID] = okx_entry(
        platform_id="REG-1", client_id="A" * 32, state="live"
    )
    context = recovery_context(submitted_at=datetime.now(UTC) - timedelta(minutes=5))

    assert await adapter.fetch_platform_order_snapshot(context) is None


async def test_modify_is_rejected_for_okx(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    with pytest.raises(UnsupportedOrderTypeError, match="modification is not certified"):
        await adapter.modify_order(
            OrderModification(client_order_id=CLIENT_ORDER_ID, price=Decimal("31000"))
        )

    assert all(name != "edit_order" for name, _ in exchange.calls)
