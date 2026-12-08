"""Private stream supervision, reconnect, gap repair, and shutdown tests.

A fake CCXT Pro client drives the real supervisor through deterministic queues,
so task failure, backoff, recovery ordering, and shutdown are observable without
a network or a live account. The recovery path is pinned end to end: a stream
loss announces disconnection, the gap repair republishes missed state, a fill
seen by both paths publishes once, and the recovered stream announces
connection last.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import ccxt.pro as ccxt_pro
import pytest

import unified_trading_execution.ccxt.adapter as adapter_module
from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.events import (
    BalanceUpdateEvent,
    ConnectionStateEvent,
    EventBus,
    FillEvent,
    OrderStatusEvent,
)
from unified_trading_execution.types.enums import AssetClass, OrderStatus
from unified_trading_execution.types.instrument import Instrument

BASE_MS = 1_700_000_000_000

BTC_USD_SPOT = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
)

BTC_USD_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.FUTURES,
    currency="USD",
    multiplier=1,
    platform_symbol="BTC/USD:USD",
)

SPOT_MARKET: dict[str, Any] = {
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
    "limits": {"amount": {"min": 6e-05, "max": None}, "price": {"min": None, "max": None}},
}

ALL_CAPABILITIES = frozenset(ProfileCapability)

OKX_LINEAR_DEMO = ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)
OKX_VENUE_CLIENT_ID = "0123abcd0123abcd0123abcd0123abcd"
OKX_SWAP_MARKET: dict[str, Any] = {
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


def order_entry(**overrides: object) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": "OID-1",
        "symbol": "BTC/USD",
        "type": "limit",
        "side": "buy",
        "amount": "0.5",
        "price": "100",
        "filled": "0",
        "average": None,
        "status": "open",
        "timeInForce": "GTC",
        "timestamp": BASE_MS,
        "lastUpdateTimestamp": BASE_MS,
        "clientOrderId": "cid-1",
        "stopLossPrice": None,
        "takeProfitPrice": None,
        "reduceOnly": False,
    }
    entry.update(overrides)
    return entry


def trade_entry(**overrides: object) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": "T-1",
        "symbol": "BTC/USD",
        "order": "OID-1",
        "amount": "0.25",
        "price": "25000.5",
        "timestamp": BASE_MS,
        "fee": {"currency": "USD", "cost": "1.25"},
    }
    entry.update(overrides)
    return entry


class FakeProExchange:
    """A CCXT Pro client whose private watches are deterministic queues."""

    urls: ClassVar[dict[str, Any]] = {"api": "https://api.example", "test": None, "demo": None}
    rateLimit = 1000

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {SPOT_MARKET["symbol"]: dict(SPOT_MARKET)}
        self.precisionMode = 4
        self.timeframes = {"1m": "1m"}
        self.closed = False
        self.sandbox: bool | None = None
        self.watch_calls: list[str] = []
        self.cancelled = 0
        self.rest_calls: list[tuple[str, object]] = []
        self.queues: dict[str, asyncio.Queue[Any]] = {
            "orders": asyncio.Queue(),
            "trades": asyncio.Queue(),
            "balance": asyncio.Queue(),
            "positions": asyncio.Queue(),
        }
        self.open_orders_response: list[Mapping[str, object]] = []
        self.trades_response: list[Mapping[str, object]] = []

    async def load_markets(self) -> None:
        pass

    def set_sandbox_mode(self, enabled: bool) -> None:
        self.sandbox = enabled

    async def close(self) -> None:
        self.closed = True

    async def _watch(self, name: str) -> Any:
        self.watch_calls.append(name)
        try:
            item = await self.queues[name].get()
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        if isinstance(item, BaseException):
            raise item
        return item

    async def watch_orders(self) -> Any:
        return await self._watch("orders")

    async def watch_my_trades(self) -> Any:
        return await self._watch("trades")

    async def watch_balance(self) -> Any:
        return await self._watch("balance")

    async def watch_positions(self) -> Any:
        return await self._watch("positions")

    async def fetch_open_orders(
        self,
        symbol: object = None,
        since: object = None,
        limit: object = None,
        params: object = None,
    ) -> list[Mapping[str, object]]:
        self.rest_calls.append(("fetch_open_orders", params))
        return list(self.open_orders_response)

    async def fetch_my_trades(
        self,
        symbol: object = None,
        since: object = None,
        limit: object = None,
        params: object = None,
    ) -> list[Mapping[str, object]]:
        self.rest_calls.append(("fetch_my_trades", since))
        return list(self.trades_response)

    async def fetch_closed_orders(
        self,
        symbol: object = None,
        since: object = None,
        limit: object = None,
        params: object = None,
    ) -> list[Mapping[str, object]]:
        self.rest_calls.append(("fetch_closed_orders", since))
        return []


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeProExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeProExchange:
        instance = FakeProExchange(parameters)
        self.instances.append(instance)
        return instance


class OkxRecordingFactory(RecordingFactory):
    """A factory whose fake client loads a linear swap market."""

    def __call__(self, parameters: Mapping[str, Any]) -> FakeProExchange:
        instance = super().__call__(parameters)
        instance.markets = {OKX_SWAP_MARKET["symbol"]: dict(OKX_SWAP_MARKET)}
        return instance


async def _no_sleep(_seconds: float) -> None:
    await asyncio.sleep(0)


@pytest.fixture
def fast_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run reconnect backoff at zero delay so recovery is immediate in tests."""
    real = adapter_module.StreamSupervisor

    def build(*args: Any, **kwargs: Any) -> Any:
        kwargs.setdefault("sleep", _no_sleep)
        kwargs.setdefault("initial_backoff_seconds", 0.01)
        kwargs.setdefault("max_backoff_seconds", 0.01)
        return real(*args, **kwargs)

    monkeypatch.setattr(adapter_module, "StreamSupervisor", build)


def build_adapter(
    *,
    bus: EventBus,
    capabilities: frozenset[ProfileCapability],
) -> CcxtAdapter:
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=ExchangeProfileKey("kraken", CcxtMarketType.SPOT),
                status=CertificationStatus.MOCK_TESTED,
                capabilities=capabilities,
            ),
        )
    )
    return CcxtAdapter(CcxtConfig("kraken"), event_bus=bus, profile_registry=registry)


async def wait_until(predicate: Callable[[], bool], *, timeout: float = 2.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError("condition was not met before the timeout")
        await asyncio.sleep(0.005)


@pytest.mark.usefixtures("fast_backoff")
async def test_connect_starts_one_task_per_available_channel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = RecordingFactory()
    monkeypatch.setattr(ccxt_pro, "kraken", factory)
    bus = EventBus()
    adapter = build_adapter(bus=bus, capabilities=ALL_CAPABILITIES)

    await adapter.connect()
    try:
        assert factory.instances
        exchange = factory.instances[0]
        await wait_until(lambda: len(exchange.watch_calls) >= 3)
        assert set(exchange.watch_calls) == {"orders", "trades", "balance"}
        assert "positions" not in exchange.watch_calls
        assert adapter.streams_connected is True
    finally:
        await adapter.disconnect()

    assert exchange.closed is True
    assert exchange.cancelled == 3
    assert adapter.streams_connected is False


@pytest.mark.usefixtures("fast_backoff")
async def test_stream_updates_publish_normalized_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = RecordingFactory()
    monkeypatch.setattr(ccxt_pro, "kraken", factory)
    bus = EventBus()
    orders: list[OrderStatusEvent] = []
    fills: list[FillEvent] = []
    balances: list[BalanceUpdateEvent] = []
    bus.subscribe(OrderStatusEvent, orders.append)
    bus.subscribe(FillEvent, fills.append)
    bus.subscribe(BalanceUpdateEvent, balances.append)
    adapter = build_adapter(bus=bus, capabilities=ALL_CAPABILITIES)

    await adapter.connect()
    try:
        exchange = factory.instances[0]
        await wait_until(lambda: len(exchange.watch_calls) >= 3)

        exchange.queues["orders"].put_nowait(order_entry())
        exchange.queues["trades"].put_nowait(trade_entry())
        exchange.queues["balance"].put_nowait({"free": {"BTC": "1"}, "used": {"BTC": "0"}})

        await wait_until(lambda: bool(orders and fills and balances))

        assert orders[0].order.platform_order_id == "OID-1"
        assert orders[0].order.client_order_id == "cid-1"
        assert orders[0].order.status is OrderStatus.OPEN
        assert orders[0].adapter_name == "ccxt"
        assert fills[0].fill.platform_fill_id == "T-1"
        assert fills[0].fill.client_order_id == "cid-1"
        assert balances[0].balance.currency == "BTC"
    finally:
        await adapter.disconnect()


@pytest.mark.usefixtures("fast_backoff")
async def test_channel_failure_announces_loss_then_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = RecordingFactory()
    monkeypatch.setattr(ccxt_pro, "kraken", factory)
    bus = EventBus()
    states: list[ConnectionStateEvent] = []
    bus.subscribe(ConnectionStateEvent, states.append)
    adapter = build_adapter(bus=bus, capabilities=ALL_CAPABILITIES)

    await adapter.connect()
    try:
        exchange = factory.instances[0]
        await wait_until(lambda: len(exchange.watch_calls) >= 3)
        assert [event.connected for event in states] == [True]

        exchange.queues["orders"].put_nowait(RuntimeError("socket dropped"))
        await wait_until(lambda: len(states) >= 2)
        assert [event.connected for event in states] == [True, False]

        exchange.queues["orders"].put_nowait(order_entry())
        await wait_until(lambda: len(states) >= 3)
        assert [event.connected for event in states] == [True, False, True]

        rest_names = [name for name, _ in exchange.rest_calls]
        assert "fetch_open_orders" in rest_names
        assert "fetch_my_trades" in rest_names
        fill_since = [since for name, since in exchange.rest_calls if name == "fetch_my_trades"]
        assert fill_since and fill_since[0] is not None
    finally:
        await adapter.disconnect()


@pytest.mark.usefixtures("fast_backoff")
async def test_recovery_repairs_gaps_without_duplicate_fills(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = RecordingFactory()
    monkeypatch.setattr(ccxt_pro, "kraken", factory)
    bus = EventBus()
    states: list[ConnectionStateEvent] = []
    fills: list[FillEvent] = []
    bus.subscribe(ConnectionStateEvent, states.append)
    bus.subscribe(FillEvent, fills.append)
    adapter = build_adapter(bus=bus, capabilities=ALL_CAPABILITIES)

    await adapter.connect()
    try:
        exchange = factory.instances[0]
        await wait_until(lambda: len(exchange.watch_calls) >= 3)

        streamed = trade_entry()
        exchange.queues["trades"].put_nowait(streamed)
        await wait_until(lambda: len(fills) == 1)

        # The same trade is visible to the REST snapshot the recovery reads.
        exchange.trades_response = [dict(streamed)]

        exchange.queues["orders"].put_nowait(RuntimeError("socket dropped"))
        await wait_until(lambda: len(states) >= 2)
        exchange.queues["orders"].put_nowait(order_entry())
        await wait_until(lambda: len(states) >= 3)

        assert [event.connected for event in states] == [True, False, True]
        assert len(fills) == 1, "the gap repair must not republish a seen fill"
    finally:
        await adapter.disconnect()


@pytest.mark.usefixtures("fast_backoff")
async def test_disconnect_cancels_every_stream_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = RecordingFactory()
    monkeypatch.setattr(ccxt_pro, "kraken", factory)
    bus = EventBus()
    states: list[ConnectionStateEvent] = []
    bus.subscribe(ConnectionStateEvent, states.append)
    adapter = build_adapter(bus=bus, capabilities=ALL_CAPABILITIES)

    await adapter.connect()
    exchange = factory.instances[0]
    await wait_until(lambda: len(exchange.watch_calls) >= 3)

    await adapter.disconnect()

    assert exchange.cancelled >= 3
    assert exchange.closed is True
    assert adapter.streams_connected is False
    assert [event.connected for event in states] == [True, False]


@pytest.mark.usefixtures("fast_backoff")
async def test_stream_capability_follows_the_supervisor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = RecordingFactory()
    monkeypatch.setattr(ccxt_pro, "kraken", factory)
    bus = EventBus()
    adapter = build_adapter(bus=bus, capabilities=ALL_CAPABILITIES)

    assert adapter.capability_matrix(BTC_USD_SPOT).supports(ProfileCapability.STREAMS) is False

    await adapter.connect()
    try:
        exchange = factory.instances[0]
        await wait_until(lambda: len(exchange.watch_calls) >= 3)
        assert adapter.capability_matrix(BTC_USD_SPOT).supports(ProfileCapability.STREAMS) is True
    finally:
        await adapter.disconnect()

    assert adapter.capability_matrix(BTC_USD_SPOT).supports(ProfileCapability.STREAMS) is False


async def test_profile_without_stream_evidence_uses_the_rest_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "kraken", factory)

    def forbidden(_parameters: Mapping[str, Any]) -> Any:
        raise AssertionError("a profile without STREAMS evidence must not build ccxt.pro")

    monkeypatch.setattr(ccxt_pro, "kraken", forbidden)
    bus = EventBus()
    adapter = build_adapter(bus=bus, capabilities=frozenset({ProfileCapability.ORDER_TYPES}))

    await adapter.connect()
    try:
        assert factory.instances
        assert factory.instances[0].watch_calls == []
        assert adapter.streams_connected is False
    finally:
        await adapter.disconnect()


@pytest.mark.usefixtures("fast_backoff")
async def test_okx_streamed_order_joins_the_rest_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = OkxRecordingFactory()
    monkeypatch.setattr(ccxt_pro, "okx", factory)
    bus = EventBus()
    orders: list[OrderStatusEvent] = []
    bus.subscribe(OrderStatusEvent, orders.append)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=OKX_LINEAR_DEMO,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=ALL_CAPABILITIES,
            ),
        )
    )
    adapter = CcxtAdapter(
        CcxtConfig(
            "okx",
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
            environment=CcxtEnvironment.DEMO,
            account_mode="net",
        ),
        event_bus=bus,
        profile_registry=registry,
    )

    await adapter.connect()
    try:
        exchange = factory.instances[0]
        assert exchange.sandbox is True
        await wait_until(lambda: len(exchange.watch_calls) >= 4)
        assert set(exchange.watch_calls) == {"orders", "trades", "balance", "positions"}

        exchange.queues["orders"].put_nowait(
            order_entry(
                symbol="BTC/USD:USD",
                clientOrderId=OKX_VENUE_CLIENT_ID,
                status=None,
                info={"clOrdId": OKX_VENUE_CLIENT_ID, "state": "live", "ordType": "limit"},
            )
        )
        await wait_until(lambda: bool(orders))

        assert orders[0].order.client_order_id == "0123abcd-0123-abcd-0123-abcd0123abcd"
        assert orders[0].order.status is OrderStatus.OPEN
    finally:
        await adapter.disconnect()


@pytest.mark.usefixtures("fast_backoff")
async def test_shipped_okx_profile_starts_streams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = OkxRecordingFactory()
    monkeypatch.setattr(ccxt_pro, "okx", factory)

    def forbidden(_parameters: Mapping[str, Any]) -> Any:
        raise AssertionError("the shipped OKX profile must build ccxt.pro, not ccxt.async_support")

    monkeypatch.setattr(ccxt_async, "okx", forbidden)
    adapter = CcxtAdapter(
        CcxtConfig(
            "okx",
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
            environment=CcxtEnvironment.DEMO,
            account_mode="net",
        )
    )

    await adapter.connect()
    try:
        exchange = factory.instances[0]
        await wait_until(lambda: len(exchange.watch_calls) >= 4)
        assert set(exchange.watch_calls) == {"orders", "trades", "balance", "positions"}
        assert adapter.streams_connected is True
        assert adapter.capability_matrix(BTC_USD_SWAP).supports(ProfileCapability.STREAMS) is True
    finally:
        await adapter.disconnect()

    assert adapter.capability_matrix(BTC_USD_SWAP).supports(ProfileCapability.STREAMS) is False
