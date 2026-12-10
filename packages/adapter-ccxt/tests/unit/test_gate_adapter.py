"""Gate linear swap adapter wiring against a scripted testnet venue.

The fake reproduces the shape the adapter depends on: regular orders and
``price_orders`` trigger orders arrive from different listings selected by
``params={"trigger": True}``, the client id lives in ``text`` with a ``t-``
prefix, position protection is owned trigger orders carrying deterministic
``t-ute<hash>`` ids, positions report no unified id, and private watch calls
need the account ``uid``.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import ccxt.async_support as ccxt_async
import pytest
from ccxt.base import errors as ccxt_errors

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.orders import to_gate_client_order_id
from unified_trading_execution.ccxt.profiles import (
    DEFAULT_PROFILE_REGISTRY,
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.ccxt.protection import (
    gate_protection_client_order_ids,
    gate_protection_prefix,
)
from unified_trading_execution.ccxt.reconciliation import PAGE_SIZE
from unified_trading_execution.errors import OrderNotFoundError, UnsupportedOrderTypeError
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    OrderRecoveryContext,
    OrderResolutionKind,
    OrderSubmissionIntent,
    OrderSubmissionState,
    TpSlAttachment,
    UnifiedOrder,
)

CLIENT_ORDER_ID = "6d1b345e-2821-40e2-ad83-4ecb18a06876"
NOW = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
OPENED_MS = 1_796_386_476_789
GATE_UID = "64008467"

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=1,
    platform_symbol="BTC/USDT:USDT",
)

GATE_KEY = ExchangeProfileKey("gate", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)

GATE_MARKET: dict[str, Any] = {
    "id": "BTC_USDT",
    "symbol": "BTC/USDT:USDT",
    "base": "BTC",
    "quote": "USDT",
    "settle": "USDT",
    "settleId": "USDT",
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
    "precision": {"amount": 0.001, "price": 0.1},
    "limits": {"amount": {"min": 0.001, "max": None}, "price": {"min": None, "max": None}},
}


def public(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in entry.items() if not key.startswith("_")}


def is_trigger(entry: Mapping[str, Any]) -> bool:
    info = entry.get("info")
    return isinstance(info, Mapping) and isinstance(info.get("trigger"), Mapping)


def is_protection(entry: Mapping[str, Any]) -> bool:
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return False
    initial = info.get("initial")
    if not isinstance(initial, Mapping):
        return False
    text = initial.get("text")
    return isinstance(text, str) and text.startswith(gate_protection_prefix(POSITION_ID))


class FakeGateExchange:
    rateLimit = 1000
    precisionMode = 4
    uid: str | None = None

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.markets = {"BTC/USDT:USDT": dict(GATE_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.sandbox: list[bool] = []
        self.live: dict[str, dict[str, Any]] = {}
        self.done: list[dict[str, Any]] = []
        self.offline: list[dict[str, Any]] = []
        self.trades: list[Mapping[str, Any]] = []
        self.positions: list[Mapping[str, Any]] = []
        self._sequence = 0

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", None))

    async def close(self) -> None:
        self.calls.append(("close", None))

    def enable_demo_trading(self, enabled: bool) -> None:
        self.calls.append(("enable_demo_trading", enabled))

    def set_sandbox_mode(self, enabled: bool) -> None:
        self.sandbox.append(enabled)
        self.calls.append(("set_sandbox_mode", enabled))

    def amount_to_precision(self, symbol: str, amount: str) -> str:
        return str(amount)

    def price_to_precision(self, symbol: str, price: str) -> str:
        return str(price)

    def market(self, symbol: str) -> dict[str, Any]:
        return self.markets[symbol]

    async def privateFuturesGetSettleAccounts(self, params: Any = None) -> Any:
        self.calls.append(("privateFuturesGetSettleAccounts", params))
        return {
            "user": GATE_UID,
            "total": "1000",
            "available": "900",
            "currency": "USDT",
        }

    async def create_order(
        self, symbol: Any, order_type: Any, side: Any, amount: Any, price: Any, params: Any
    ) -> Any:
        params = params or {}
        self.calls.append(("create_order", (symbol, order_type, side, amount, price, params)))
        self._sequence += 1
        venue_id = params.get("clientOrderId") or f"t-venue{self._sequence}"
        timestamp = int(datetime.now(UTC).timestamp() * 1000)
        alias_price = next(
            (
                params[key]
                for key in ("triggerPrice", "stopLossPrice", "takeProfitPrice")
                if params.get(key) is not None
            ),
            None,
        )
        if alias_price is not None:
            rule = self._trigger_rule(params, side)
            entry = {
                "id": f"PO-{self._sequence}",
                "clientOrderId": venue_id,
                "status": "open",
                "symbol": symbol,
                "type": order_type,
                "side": side,
                "price": price,
                "triggerPrice": float(alias_price),
                "amount": str(amount),
                "filled": "0",
                "remaining": str(amount),
                "timestamp": timestamp,
                "lastTradeTimestamp": 0,
                "info": {
                    "initial": {
                        "contract": "BTC_USDT",
                        "size": str(amount),
                        "price": "0" if order_type == "market" else str(price),
                        "tif": "ioc",
                        "text": venue_id,
                        "reduce_only": bool(params.get("reduceOnly")),
                        "is_close": False,
                    },
                    "trigger": {
                        "price_type": params.get("price_type", 0),
                        "price": str(alias_price),
                        "rule": rule,
                    },
                    "status": "open",
                    "finish_as": "_new",
                    "id": self._sequence + 2_000_000_000,
                    "user": GATE_UID,
                },
                "_trigger": True,
            }
        else:
            entry = {
                "id": f"OID-{self._sequence}",
                "clientOrderId": venue_id,
                "status": "open",
                "symbol": symbol,
                "type": order_type,
                "side": side,
                "price": price,
                "triggerPrice": None,
                "amount": str(amount),
                "filled": "0",
                "remaining": str(amount),
                "timestamp": timestamp,
                "lastTradeTimestamp": timestamp,
                "info": {
                    "id": self._sequence + 1_000_000_000,
                    "text": venue_id,
                    "status": "open",
                    "finish_as": "_new",
                    "user": GATE_UID,
                    "contract": "BTC_USDT",
                    "size": str(amount),
                    "is_close": False,
                },
            }
        self.live[venue_id] = entry
        return public(entry)

    @staticmethod
    def _trigger_rule(params: Mapping[str, Any], side: Any) -> int:
        if "takeProfitPrice" in params:
            return 2 if side == "buy" else 1
        return 1 if side == "buy" else 2

    async def fetch_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        params = params or {}
        self.calls.append(("fetch_order", (order_id, symbol, params)))
        trigger = bool(params.get("trigger"))
        entry = self._by_id(order_id, trigger=trigger)
        if entry is None:
            # Finished orders the listings have not caught up to yet are
            # still served by the single order endpoint.
            entry = next(
                (
                    candidate
                    for candidate in self.offline
                    if candidate.get("id") == order_id and is_trigger(candidate) == trigger
                ),
                None,
            )
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        return public(entry)

    @staticmethod
    def _page(items: list[Any], offset: Any, limit: Any) -> list[Any]:
        start = int(offset or 0)
        if limit is None:
            return items[start:]
        return items[start : start + int(limit)]

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        params = params or {}
        self.calls.append(("fetch_open_orders", dict(params)))
        trigger = bool(params.get("trigger"))
        entries = [
            public(entry)
            for entry in self.live.values()
            if is_trigger(entry) == trigger and (symbol is None or entry.get("symbol") == symbol)
        ]
        return self._page(entries, params.get("offset"), limit)

    async def fetch_closed_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        params = params or {}
        self.calls.append(("fetch_closed_orders", (symbol, since, limit, params)))
        trigger = bool(params.get("trigger"))
        entries = [
            public(entry)
            for entry in self.done
            if is_trigger(entry) == trigger and (symbol is None or entry.get("symbol") == symbol)
        ]
        return self._page(entries, params.get("offset"), limit)

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        params = params or {}
        self.calls.append(("fetch_my_trades", (symbol, since, limit, params)))
        entries = [
            dict(trade) for trade in self.trades if symbol is None or trade.get("symbol") == symbol
        ]
        return self._page(entries, params.get("offset"), limit)

    async def fetch_positions(self, symbols: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_positions", params))
        return [dict(position) for position in self.positions]

    async def fetch_balance(self) -> Any:
        self.calls.append(("fetch_balance", None))
        return {"USDT": {"free": "900", "used": "0", "total": "900"}}

    async def fetch_ticker(self, symbol: Any = None) -> Any:
        self.calls.append(("fetch_ticker", symbol))
        return {
            "symbol": symbol,
            "last": 30000.0,
            "bid": 29999.9,
            "ask": 30000.1,
            "mark": 30000.0,
            "timestamp": int(datetime.now(UTC).timestamp() * 1000),
            "info": {},
        }

    async def cancel_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        params = params or {}
        self.calls.append(("cancel_order", (order_id, symbol, params)))
        entry = self._by_id(order_id, trigger=bool(params.get("trigger")))
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        key = next(key for key, candidate in self.live.items() if candidate is entry)
        del self.live[key]
        info = dict(entry["info"])
        info["finish_as"] = "cancelled"
        info["status"] = "finished"
        entry["info"] = info
        entry["status"] = "canceled"
        self.done.append(entry)
        return {"id": order_id}

    def _by_id(self, order_id: Any, *, trigger: bool) -> dict[str, Any] | None:
        # Gate's single order endpoint serves finished orders too, so the fake
        # searches done orders as well as live ones.
        for entry in (*self.live.values(), *self.done):
            if entry.get("id") == order_id and is_trigger(entry) == trigger:
                return entry
        return None


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeGateExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeGateExchange:
        instance = FakeGateExchange(parameters)
        self.instances.append(instance)
        return instance


TEST_REGISTRY = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=GATE_KEY,
            status=CertificationStatus.MOCK_TESTED,
        ),
    )
)


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "gate", recording)
    return recording


async def connected(factory: RecordingFactory) -> tuple[CcxtAdapter, FakeGateExchange]:
    config = CcxtConfig(
        "gate",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.SANDBOX,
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
    side: OrderSide = OrderSide.BUY,
) -> UnifiedOrder:
    if order_type is OrderType.MARKET:
        price = None
    stop_price = None
    if order_type in (OrderType.STOP, OrderType.STOP_LIMIT):
        stop_price = Decimal("31000") if side is OrderSide.BUY else Decimal("29000")
    if order_type is OrderType.STOP_LIMIT:
        price = price or Decimal("30000.1")
    return UnifiedOrder(
        instrument=BTC_USDT_SWAP,
        order_type=order_type,
        side=side,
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
        instrument=BTC_USDT_SWAP,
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


POSITION_ID = f"BTC/USDT:USDT:long:{OPENED_MS}"


def make_position(**overrides: Any) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": None,
        "symbol": "BTC/USDT:USDT",
        "contracts": 0.5,
        "side": "long",
        "timestamp": OPENED_MS,
        "info": {
            "id": 555,
            "user": GATE_UID,
            "contract": "BTC_USDT",
            "size": "1",
            "mode": "single",
            "entry_price": "30000",
        },
    }
    entry.update(overrides)
    return entry


def protection_placements(exchange: FakeGateExchange) -> list[dict[str, Any]]:
    placements = []
    for name, arguments in exchange.calls:
        if name != "create_order" or not isinstance(arguments, tuple) or len(arguments) != 6:
            continue
        params = arguments[-1]
        if isinstance(params, Mapping) and is_protection_text(params.get("clientOrderId")):
            placements.append(dict(params))
    return placements


def is_protection_text(value: Any) -> bool:
    return (
        isinstance(value, str)
        and value.startswith("t-ute")
        and gate_protection_prefix(POSITION_ID) in value
    )


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------


async def test_sandbox_environment_uses_gate_testnet(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    assert exchange.sandbox == [True]
    assert exchange.uid is None


async def test_prepare_streams_resolves_the_account_uid(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter._behavior.prepare_streams(exchange)

    assert exchange.uid == GATE_UID
    account_calls = [
        arguments for name, arguments in exchange.calls if name == "privateFuturesGetSettleAccounts"
    ]
    assert account_calls == [{"settle": "USDT"}]


async def test_prepare_streams_keeps_a_resolved_uid(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.uid = "already-set"

    await adapter._behavior.prepare_streams(exchange)

    assert exchange.uid == "already-set"
    assert not any(name == "privateFuturesGetSettleAccounts" for name, _ in exchange.calls)


async def test_shipped_profile_enables_protection_and_trailing(
    factory: RecordingFactory,
) -> None:
    shipped = DEFAULT_PROFILE_REGISTRY.resolve(GATE_KEY, account_mode="net")
    # Streams would build the ccxt.pro client, which the async fake cannot
    # subclass; the stream evidence is pinned in the profile tests instead.
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=GATE_KEY,
                status=CertificationStatus.SANDBOX_VALIDATED,
                capabilities=shipped.capabilities - {ProfileCapability.STREAMS},
                account_modes=frozenset({"net"}),
            ),
        )
    )
    adapter = CcxtAdapter(
        CcxtConfig(
            "gate",
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
            environment=CcxtEnvironment.SANDBOX,
            account_mode="net",
        ),
        profile_registry=registry,
    )
    await adapter.connect()

    matrix = adapter.capability_matrix(BTC_USDT_SWAP)

    assert matrix.supports(ProfileCapability.PROTECTION) is True
    assert matrix.supports(ProfileCapability.TRAILING) is True


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


async def test_limit_order_sends_the_gate_client_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    result = await adapter.place_order(make_order(OrderType.LIMIT))

    _, arguments = exchange.calls[-1]
    symbol, order_type, side, amount, price, params = arguments
    assert (symbol, order_type, side, amount, price) == (
        "BTC/USDT:USDT",
        "limit",
        "buy",
        "0.5",
        "30000.1",
    )
    assert params["clientOrderId"].startswith("t-")
    assert "triggerPrice" not in params
    assert result.status is OrderStatus.OPEN


async def test_market_order_omits_the_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET))

    _, arguments = exchange.calls[-1]
    assert arguments[1] == "market"
    assert arguments[4] is None


async def test_stop_order_sends_the_trigger_price_alias(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP))

    _, arguments = exchange.calls[-1]
    order_type, price, params = arguments[1], arguments[4], arguments[-1]
    assert (order_type, price) == ("market", None)
    assert params["triggerPrice"] == "31000"
    assert "trigger" not in params


async def test_stop_limit_order_sends_trigger_and_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = exchange.calls[-1]
    order_type, price, params = arguments[1], arguments[4], arguments[-1]
    assert (order_type, price) == ("limit", "30000.1")
    assert params["triggerPrice"] == "31000"


async def test_sell_stop_triggers_below_the_market(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP, side=OrderSide.SELL))

    _, arguments = exchange.calls[-1]
    params = arguments[-1]
    assert params["triggerPrice"] == "29000"


async def test_ioc_limit_forwards_time_in_force(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.LIMIT, time_in_force=TimeInForce.IOC))

    _, arguments = exchange.calls[-1]
    assert arguments[-1]["timeInForce"] == "IOC"


async def test_limit_rejects_fok_before_any_call(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    with pytest.raises(UnsupportedOrderTypeError, match="time_in_force=FOK"):
        await adapter.place_order(make_order(OrderType.LIMIT, time_in_force=TimeInForce.FOK))

    assert not any(name == "create_order" for name, _ in exchange.calls)


# ---------------------------------------------------------------------------
# Lookups and cancel
# ---------------------------------------------------------------------------


async def test_get_order_finds_a_regular_order(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.status is OrderStatus.OPEN
    assert result.platform_order_id == "OID-1"


async def test_get_order_finds_a_trigger_order_through_the_trigger_listing(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))
    # Drop the session refs so the lookup must scan the order listings.
    adapter._order_refs.clear()
    adapter._order_hints.clear()

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.status is OrderStatus.OPEN
    assert result.platform_order_id == "PO-1"
    open_calls = [params for name, params in exchange.calls if name == "fetch_open_orders"]
    assert any(params.get("trigger") is True for params in open_calls)


async def test_get_order_uses_direct_fetch_for_known_refs(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.status is OrderStatus.OPEN
    fetch_calls = [arguments for name, arguments in exchange.calls if name == "fetch_order"]
    assert fetch_calls[-1][2] == {"trigger": True}


async def test_cancel_regular_order_reads_back_cancelled(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))

    result = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert result.status is OrderStatus.CANCELLED
    cancel_calls = [arguments for name, arguments in exchange.calls if name == "cancel_order"]
    assert cancel_calls[-1][2] == {}


async def test_cancel_trigger_order_uses_the_trigger_flag(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))

    result = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert result.status is OrderStatus.CANCELLED
    cancel_calls = [arguments for name, arguments in exchange.calls if name == "cancel_order"]
    assert cancel_calls[-1][2] == {"trigger": True}


async def test_cancel_unknown_order_raises_not_found(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(OrderNotFoundError):
        await adapter.cancel_order(CLIENT_ORDER_ID)


async def test_venue_generated_text_is_not_a_client_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.live["api-order"] = {
        "id": "VENUE-1",
        "clientOrderId": "api",
        "status": "open",
        "symbol": "BTC/USDT:USDT",
        "type": "market",
        "side": "sell",
        "price": None,
        "triggerPrice": None,
        "amount": "1",
        "filled": "0",
        "timestamp": int(NOW.timestamp() * 1000),
        "info": {"text": "api", "finish_as": "_new", "status": "open"},
    }

    assert await adapter.get_order_by_client_id(CLIENT_ORDER_ID) is None


# ---------------------------------------------------------------------------
# Recovery
# ---------------------------------------------------------------------------


async def test_recover_order_finds_the_submitted_order(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))

    resolution = await adapter.recover_order(recovery_context(submitted_at=NOW))

    assert resolution.kind is OrderResolutionKind.FOUND


async def test_recover_order_reports_absence_after_empty_lookups(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    resolution = await adapter.recover_order(recovery_context(submitted_at=NOW))

    assert resolution.kind is OrderResolutionKind.ABSENT


# ---------------------------------------------------------------------------
# Account reads
# ---------------------------------------------------------------------------


async def test_open_orders_skip_owned_protection_entries(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]
    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    orders = await adapter.fetch_open_orders()

    assert orders == {}


async def test_fills_join_through_the_trade_text(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))
    venue_id = next(iter(exchange.live))
    exchange.trades = [
        {
            "id": "T-1",
            "symbol": "BTC/USDT:USDT",
            "order": "OID-1",
            "side": "buy",
            "price": "30000.1",
            "amount": "0.5",
            "fee": {"cost": "0.1", "currency": "USDT"},
            "timestamp": int(NOW.timestamp() * 1000),
            "info": {"text": venue_id, "order_id": "OID-1"},
        }
    ]

    fills = await adapter.fetch_fills()

    assert set(fills) == {CLIENT_ORDER_ID}
    assert fills[CLIENT_ORDER_ID][0].platform_fill_id == "T-1"


async def test_fired_trigger_fill_joins_through_the_spawned_child(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))
    venue_id = next(iter(exchange.live))
    parent = exchange.live.pop(venue_id)
    info = dict(parent["info"])
    info["finish_as"] = "succeeded"
    info["status"] = "finished"
    # Gate reports trade_id as an integer; the fill's order id is its string.
    info["trade_id"] = 82472173733124315
    parent["info"] = info
    parent["status"] = "closed"
    exchange.done.append(parent)
    exchange.trades = [
        {
            "id": "T-9",
            "symbol": "BTC/USDT:USDT",
            "order": "82472173733124315",
            "side": "buy",
            "price": "31000",
            "amount": "0.5",
            "fee": {"cost": "0.1", "currency": "USDT"},
            "timestamp": int(NOW.timestamp() * 1000),
            "info": {"text": "ao-2130593149217669120", "order_id": "82472173733124315"},
        }
    ]

    fills = await adapter.fetch_fills()

    assert set(fills) == {CLIENT_ORDER_ID}
    assert fills[CLIENT_ORDER_ID][0].platform_fill_id == "T-9"


async def test_fired_trigger_fill_joins_before_the_listing_catches_up(
    factory: RecordingFactory,
) -> None:
    """The child trade's ``ao-<parent id>`` text joins without history lag.

    Gate's finished price-order listing trails the fill itself; the spawned
    child's trade already carries ``ao-<parent order id>``, which resolves
    through the order refs recorded at submission.
    """
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))
    parent = next(iter(exchange.live.values()))
    parent_id = parent["id"]
    exchange.trades = [
        {
            "id": "T-10",
            "symbol": "BTC/USDT:USDT",
            "order": "82472173733124315",
            "side": "buy",
            "price": "31000",
            "amount": "0.5",
            "fee": {"cost": "0.1", "currency": "USDT"},
            "timestamp": int(NOW.timestamp() * 1000),
            "info": {"text": f"ao-{parent_id}", "order_id": "82472173733124315"},
        }
    ]

    fills = await adapter.fetch_fills()

    assert set(fills) == {CLIENT_ORDER_ID}
    assert fills[CLIENT_ORDER_ID][0].platform_fill_id == "T-10"


async def test_spawned_child_join_overrides_the_orphan_ccxt_key(
    factory: RecordingFactory,
) -> None:
    """A stream-imported child pins ``ccxt-<id>``; the ``ao-`` join wins.

    While the spawned order rests, order payloads import it as an orphan
    with a synthesized ``ccxt-`` client id recorded in ``_order_refs``. The
    trade's ``ao-<parent id>`` text must override that placeholder so the
    fill files under the trigger's real client id.
    """
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))
    parent = next(iter(exchange.live.values()))
    parent_id = parent["id"]
    child_id = "82472173733124315"
    adapter._order_refs[f"ccxt-{child_id}"] = child_id
    exchange.trades = [
        {
            "id": "T-11",
            "symbol": "BTC/USDT:USDT",
            "order": child_id,
            "side": "buy",
            "price": "31000",
            "amount": "0.5",
            "fee": {"cost": "0.1", "currency": "USDT"},
            "timestamp": int(NOW.timestamp() * 1000),
            "info": {"text": f"ao-{parent_id}", "order_id": child_id},
        }
    ]

    fills = await adapter.fetch_fills()

    assert set(fills) == {CLIENT_ORDER_ID}
    assert fills[CLIENT_ORDER_ID][0].platform_fill_id == "T-11"


def _trade(fill_id: str, *, order: str = "OID-1", text: str = "") -> dict[str, Any]:
    return {
        "id": fill_id,
        "symbol": "BTC/USDT:USDT",
        "order": order,
        "side": "buy",
        "price": "30000.1",
        "amount": "0.5",
        "fee": {"cost": "0.1", "currency": "USDT"},
        "timestamp": int(NOW.timestamp() * 1000),
        "info": {"text": text, "order_id": order},
    }


async def test_fills_backfill_settle_trades_on_a_flat_book(
    factory: RecordingFactory,
) -> None:
    """No hints, positions, or open orders: fills still come back.

    After a restart the candidate symbol set is empty, so the venue falls
    back to the settle scoped trades listing — the only way a trigger that
    fired while the engine was down can backfill its fill.
    """
    adapter, exchange = await connected(factory)
    exchange.trades = [_trade("T-flat", order="999", text=to_gate_client_order_id(CLIENT_ORDER_ID))]

    fills = await adapter.fetch_fills(since=NOW)

    assert set(fills) == {CLIENT_ORDER_ID}
    assert fills[CLIENT_ORDER_ID][0].platform_fill_id == "T-flat"
    trade_calls = [arguments for name, arguments in exchange.calls if name == "fetch_my_trades"]
    assert len(trade_calls) == 1
    symbol, _since, limit, params = trade_calls[0]
    assert symbol is None
    assert limit == PAGE_SIZE
    assert params == {"offset": 0}
    open_calls = [params for name, params in exchange.calls if name == "fetch_open_orders"]
    assert open_calls and all("offset" in params for params in open_calls)


async def test_fills_paginate_trades_past_one_page(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))
    venue_id = next(iter(exchange.live))
    exchange.trades = [_trade(f"T-{index}", text=venue_id) for index in range(PAGE_SIZE + 1)]

    fills = await adapter.fetch_fills()

    assert len(fills[CLIENT_ORDER_ID]) == PAGE_SIZE + 1
    trade_calls = [arguments for name, arguments in exchange.calls if name == "fetch_my_trades"]
    offsets = [arguments[3].get("offset") for arguments in trade_calls]
    assert offsets == [0, PAGE_SIZE]


async def test_fills_paginate_the_closed_order_history(factory: RecordingFactory) -> None:
    """An unresolved trade pulls finished orders; that listing paginates too."""
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))
    exchange.trades = [_trade("T-orphan", order="424242", text="ao-1")]
    for index in range(PAGE_SIZE + 1):
        exchange.done.append(
            {
                "id": f"D-{index}",
                "symbol": "BTC/USDT:USDT",
                "status": "closed",
                "timestamp": int(NOW.timestamp() * 1000),
                "info": {"status": "finished", "finish_as": "succeeded"},
            }
        )

    fills = await adapter.fetch_fills()

    # The orphan fill keeps its namespaced venue key rather than a client id.
    assert set(fills) == {"ccxt-424242"}
    closed_calls = [
        arguments for name, arguments in exchange.calls if name == "fetch_closed_orders"
    ]
    regular = [arguments for arguments in closed_calls if not arguments[3].get("trigger")]
    assert [arguments[3].get("offset") for arguments in regular] == [0, PAGE_SIZE]
    assert all(arguments[2] == PAGE_SIZE for arguments in regular)


async def test_spawned_child_join_reads_the_parent_order_directly(
    factory: RecordingFactory,
) -> None:
    """A fresh adapter joins through ``fetch_order``, not the lagging listing.

    The finished ``price_orders`` listing trails the fill by minutes, but the
    ``ao-<parent id>`` trade text names the parent directly and the
    single order endpoint serves finished orders immediately.
    """
    adapter, exchange = await connected(factory)
    venue_cid = to_gate_client_order_id(CLIENT_ORDER_ID)
    exchange.offline.append(
        {
            "id": "PO-777",
            "clientOrderId": venue_cid,
            "status": "closed",
            "symbol": "BTC/USDT:USDT",
            "type": "market",
            "side": "sell",
            "price": None,
            "triggerPrice": 29000.0,
            "amount": "0.5",
            "filled": "0.5",
            "timestamp": int(NOW.timestamp() * 1000),
            "info": {
                "id": 777,
                "status": "finished",
                "finish_as": "succeeded",
                "trade_id": 0,
                "trigger": {"price": "29000", "rule": 1},
                "initial": {"text": venue_cid},
            },
        }
    )
    exchange.trades = [_trade("T-direct", order="CHILD-9", text="ao-PO-777")]

    fills = await adapter.fetch_fills()

    assert set(fills) == {CLIENT_ORDER_ID}
    assert fills[CLIENT_ORDER_ID][0].platform_fill_id == "T-direct"
    fetch_calls = [arguments for name, arguments in exchange.calls if name == "fetch_order"]
    assert ("PO-777", "BTC/USDT:USDT", {"trigger": True}) in fetch_calls


async def test_balance_stream_deltas_normalize_to_empty(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    normalized = adapter._behavior.normalize_balance_entry(
        {"currency": "usdt", "change": "-0.5", "type": "fee"}
    )

    assert normalized == {"free": {}, "used": {}, "total": {}}


async def test_positions_report_the_derived_leg_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    positions = await adapter.fetch_positions()

    assert [position.position_id for position in positions] == [POSITION_ID]


def stream_position_entry(**overrides: Any) -> dict[str, Any]:
    """One ccxt-parsed position row as the Gate WS channel delivers it."""
    entry: dict[str, Any] = {
        "id": None,
        "symbol": "BTC/USDT:USDT",
        "contracts": 1.0,
        "contractSize": 1.0,
        "side": "long",
        "timestamp": OPENED_MS,
        "entryPrice": 30000.0,
        "info": {"contract": "BTC_USDT", "size": "1", "user": GATE_UID},
    }
    entry.update(overrides)
    return entry


async def test_stream_position_delta_without_open_time_has_no_leg_id(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    behavior = adapter._behavior

    # The subscribe time snapshot row carries open_time via timestamp.
    full = behavior.translate_stream_position(
        stream_position_entry(), instrument=BTC_USDT_SWAP, fallback_time=NOW
    )
    assert full.position_id == POSITION_ID

    # Incremental deltas carry no timestamp/open_time, so no leg id can be
    # derived — the deduplicator drops them and REST stays authoritative.
    delta = behavior.translate_stream_position(
        stream_position_entry(timestamp=None, contracts=2.0),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )
    assert delta.position_id is None

    flat = behavior.translate_stream_position(
        stream_position_entry(timestamp=None, contracts=0.0, entryPrice=0.0),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )
    assert flat.position_id is None
    assert flat.quantity == 0


# ---------------------------------------------------------------------------
# Position protection (owned price_orders trigger legs)
# ---------------------------------------------------------------------------


async def test_modify_places_two_owned_trigger_legs(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    placements = protection_placements(exchange)
    assert len(placements) == 2
    legs = {}
    for params in placements:
        key = params.get("takeProfitPrice", params.get("stopLossPrice"))
        legs[key] = params
    take_profit = legs["35000"]
    stop_loss = legs["28000"]
    assert take_profit["clientOrderId"].startswith("t-ute")
    assert stop_loss["clientOrderId"].startswith("t-ute")
    assert take_profit["clientOrderId"] != stop_loss["clientOrderId"]
    assert take_profit["reduceOnly"] is True
    assert stop_loss["reduceOnly"] is True
    # Market on trigger: no execution price is sent.
    assert "price" not in take_profit or take_profit.get("price") is None


async def test_get_reads_back_the_placed_protection(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    result = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)

    assert result is not None
    take_profit, stop_loss = result
    assert take_profit is not None and take_profit.trigger_price == Decimal("35000")
    assert stop_loss is not None and stop_loss.trigger_price == Decimal("28000")


async def test_reprice_cancels_owned_orders_before_replacing(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    first_ids = set(exchange.live)
    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("36000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    cancel_calls = [arguments for name, arguments in exchange.calls if name == "cancel_order"]
    assert len(cancel_calls) == 2
    assert all(arguments[2] == {"trigger": True} for arguments in cancel_calls)
    assert len(protection_placements(exchange)) == 4
    assert set(exchange.live) != first_ids


async def test_clear_take_profit_keeps_the_stop_loss(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, take_profit=True)

    placements = protection_placements(exchange)
    assert len(placements) == 3
    reprice = placements[-1]
    assert "stopLossPrice" in reprice
    assert "takeProfitPrice" not in reprice

    result = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)
    assert result is not None
    take_profit, stop_loss = result
    assert take_profit is None
    assert stop_loss is not None and stop_loss.trigger_price == Decimal("28000")


async def test_short_position_places_buy_legs(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position(side="short")]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID.replace("long", "short"),
        take_profit=TpSlAttachment(trigger_price=Decimal("28000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("32000")),
    )

    buys = [
        arguments[-1]
        for name, arguments in exchange.calls
        if name == "create_order" and arguments[2] == "buy"
    ]
    assert len(buys) == 2
    assert {"takeProfitPrice", "stopLossPrice"} == {
        key for params in buys for key in ("takeProfitPrice", "stopLossPrice") if key in params
    }


async def test_modify_on_a_missing_position_clears_and_raises(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    with pytest.raises(OrderNotFoundError):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            POSITION_ID,
            stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
        )
    assert protection_placements(exchange) == []


async def test_modify_on_a_flat_position_clears_owned_and_raises(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    exchange.positions = [make_position(contracts=0)]

    with pytest.raises(OrderNotFoundError):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            POSITION_ID,
            take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        )
    live_protection = [
        entry for entry in exchange.live.values() if is_trigger(entry) and is_protection(entry)
    ]
    assert live_protection == []


async def test_limit_execution_price_is_rejected_before_any_venue_call(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    with pytest.raises(ValueError, match="market execution on trigger"):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            POSITION_ID,
            stop_loss=TpSlAttachment(trigger_price=Decimal("28000"), limit_price=Decimal("27900")),
        )
    assert protection_placements(exchange) == []


async def test_protection_ids_stay_within_the_gate_text_cap() -> None:
    take_profit, stop_loss = gate_protection_client_order_ids(
        POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        take_profit_type="0",
        stop_loss_type="0",
    )

    for leg_id in (take_profit, stop_loss):
        assert leg_id is not None
        assert leg_id.startswith("t-ute")
        assert len(leg_id) <= 28
    assert take_profit != stop_loss
