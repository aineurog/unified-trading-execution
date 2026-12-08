"""Bitget linear swap adapter wiring against a scripted demo venue.

The fake reproduces the shape the adapter depends on: regular orders and
``normal_plan`` trigger orders arrive from different listings, the venue client
id lives in ``clientOid``, position TP/SL and trailing plans are different plan
types, and fills are symbol scoped.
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
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.errors import (
    OrderNotFoundError,
    PlatformError,
    UnsupportedOrderTypeError,
)
from unified_trading_execution.trailing.types import TrailingBasis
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
BITGET_CLIENT_ORDER_ID = CLIENT_ORDER_ID.replace("-", "")
NOW = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=1,
    platform_symbol="BTC/USDT:USDT",
)

BITGET_MARKET: dict[str, Any] = {
    "id": "BTCUSDT",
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


def is_plan(entry: Mapping[str, Any]) -> bool:
    info = entry.get("info")
    return isinstance(info, Mapping) and bool(info.get("planType"))


class FakeBitgetExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.options.setdefault("uta", False)
        self.markets = {"BTC/USDT:USDT": dict(BITGET_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.demo_enabled: list[bool] = []
        self.live: dict[str, dict[str, Any]] = {}
        self.done: list[dict[str, Any]] = []
        self.trades: list[Mapping[str, Any]] = []
        self.positions: list[Mapping[str, Any]] = []
        self._sequence = 0

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", None))

    async def close(self) -> None:
        self.calls.append(("close", None))

    def enable_demo_trading(self, enabled: bool) -> None:
        self.demo_enabled.append(enabled)

    def set_sandbox_mode(self, enabled: bool) -> None:
        self.calls.append(("set_sandbox_mode", enabled))

    def amount_to_precision(self, symbol: str, amount: str) -> str:
        return amount

    def price_to_precision(self, symbol: str, price: str) -> str:
        return price

    def market(self, symbol: str) -> dict[str, Any]:
        return self.markets[symbol]

    async def privateMixPostV2MixOrderPlacePosTpsl(self, request: Any) -> Any:
        self.calls.append(("place_pos_tpsl", request))
        created = []
        for key, plan_type in (("stopSurplus", "pos_profit"), ("stopLoss", "pos_loss")):
            trigger = request.get(f"{key}TriggerPrice")
            if trigger is None:
                continue
            self._sequence += 1
            client_oid = request.get(f"{key}ClientOid") or f"TPSL-{self._sequence}"
            info = {
                "planType": plan_type,
                "planStatus": "not_trigger",
                "triggerPrice": trigger,
                "clientOid": client_oid,
                "holdSide": request.get("holdSide"),
            }
            entry = {
                "id": f"TPSL-{self._sequence}",
                "clientOrderId": client_oid,
                "status": "open",
                "symbol": "BTC/USDT:USDT",
                "type": "market",
                "side": "sell",
                "price": None,
                "triggerPrice": trigger,
                "amount": "0",
                "filled": "0",
                "timestamp": int(datetime.now(UTC).timestamp() * 1000),
                "info": info,
                "_plan": True,
            }
            self.live[client_oid] = entry
            created.append({"orderId": entry["id"], f"{key}ClientOid": client_oid})
        return {"code": "00000", "data": created}

    async def privateUtaPostV3TradePlaceStrategyOrder(self, request: Any) -> Any:
        self.calls.append(("place_uta_strategy", request))
        self._sequence += 1
        client_oid = request["clientOid"]
        entry = {
            "id": f"UTA-TPSL-{self._sequence}",
            "clientOrderId": client_oid,
            "status": "open",
            "symbol": "BTC/USDT:USDT",
            "type": "tpsl",
            "side": request.get("side"),
            "info": dict(request),
            "_plan": True,
        }
        self.live[client_oid] = entry
        return {
            "code": "00000",
            "data": {"orderId": entry["id"], "clientOid": client_oid},
        }

    async def create_order(
        self, symbol: Any, order_type: Any, side: Any, amount: Any, price: Any, params: Any
    ) -> Any:
        params = params or {}
        self.calls.append(("create_order", (symbol, order_type, side, amount, price, params)))
        venue_id = params.get("clientOrderId") or params.get("clientOid") or "venue-generated"
        self._sequence += 1
        trigger = params.get("triggerPrice") is not None
        info: dict[str, object] = {"clientOid": venue_id}
        if trigger:
            info["planType"] = "normal_plan"
            info["planStatus"] = "not_trigger"
            info["triggerPrice"] = params.get("triggerPrice")
        else:
            info["status"] = "live"
        entry: dict[str, Any] = {
            "id": f"OID-{self._sequence}",
            "clientOrderId": venue_id,
            "status": "open",
            "symbol": symbol,
            "type": order_type,
            "side": side,
            "price": price,
            "triggerPrice": params.get("triggerPrice"),
            "amount": amount,
            "filled": "0",
            "timestamp": int(datetime.now(UTC).timestamp() * 1000),
            "info": info,
            "_plan": trigger,
        }
        self.live[venue_id] = entry
        return public(entry)

    async def fetch_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        params = params or {}
        self.calls.append(("fetch_order", (order_id, symbol, params)))
        client_oid = params.get("clientOrderId") or params.get("clientOid") or order_id
        entry = self.live.get(client_oid)
        if entry is None:
            for finished in self.done:
                if finished["info"].get("clientOid") == client_oid:
                    entry = finished
                    break
        # The regular order detail endpoint does not serve plan orders.
        if entry is None or is_plan(entry):
            raise ccxt_errors.OrderNotFound(str(order_id))
        return public(entry)

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        params = params or {}
        self.calls.append(("fetch_open_orders", dict(params)))
        return self._select(self.live.values(), params, open_only=True)

    async def fetch_canceled_and_closed_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        params = params or {}
        self.calls.append(("fetch_canceled_and_closed_orders", dict(params)))
        return self._select(self.done, params, open_only=False)

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", (symbol, params)))
        return [
            dict(trade) for trade in self.trades if symbol is None or trade.get("symbol") == symbol
        ]

    async def fetch_positions(self, symbols: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_positions", params))
        product_type = (params or {}).get("productType")
        return [
            dict(position)
            for position in self.positions
            if product_type is None or position.get("_productType", "USDT-FUTURES") == product_type
        ]

    async def fetch_balance(self) -> Any:
        self.calls.append(("fetch_balance", None))
        return {}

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
        client_oid = params.get("clientOrderId") or params.get("clientOid")
        entry = self.live.pop(client_oid, None) if client_oid else None
        if entry is None:
            for key, candidate in list(self.live.items()):
                if (
                    candidate.get("id") == order_id
                    or candidate["info"].get("clientOid") == order_id
                ):
                    entry = self.live.pop(key)
                    break
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        info = dict(entry["info"])
        if info.get("planType"):
            info["planStatus"] = "cancel"
        else:
            info["status"] = "cancel"
        entry["info"] = info
        entry["status"] = "canceled"
        self.done.append(entry)
        return {"id": order_id}

    def _select(
        self,
        entries: Any,
        params: Mapping[str, Any],
        *,
        open_only: bool,
    ) -> list[dict[str, Any]]:
        plan_type = params.get("planType")
        trigger = bool(params.get("trigger"))
        strategy_type = params.get("type")
        client_oid = params.get("clientOrderId")
        selected = []
        for entry in entries:
            info = entry.get("info")
            info_plan = info.get("planType") if isinstance(info, Mapping) else None
            info_type = info.get("type") if isinstance(info, Mapping) else None
            if strategy_type == "tpsl":
                if info_type != "tpsl":
                    continue
            elif plan_type == "profit_loss":
                if info_plan not in (
                    "pos_profit",
                    "pos_loss",
                    "profit_plan",
                    "loss_plan",
                    "moving_plan",
                ):
                    continue
            elif plan_type is not None:
                if info_plan != plan_type:
                    continue
            elif trigger:
                if info_plan != "normal_plan":
                    continue
            elif info_plan:
                continue
            if client_oid is not None and entry["info"].get("clientOid") != client_oid:
                continue
            if open_only and entry.get("status") == "canceled":
                continue
            selected.append(public(entry))
        return selected


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeBitgetExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeBitgetExchange:
        instance = FakeBitgetExchange(parameters)
        self.instances.append(instance)
        return instance


TEST_REGISTRY = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=ExchangeProfileKey("bitget", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO),
            status=CertificationStatus.MOCK_TESTED,
        ),
    )
)


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "bitget", recording)
    return recording


async def connected(
    factory: RecordingFactory,
    *,
    uta: bool | None = False,
) -> tuple[CcxtAdapter, FakeBitgetExchange]:
    options: Mapping[str, object] = {} if uta is None else {"uta": uta}
    config = CcxtConfig(
        "bitget",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.DEMO,
        account_mode="net",
        options=options,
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
        instrument=BTC_USDT_SWAP,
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


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------


async def test_demo_environment_enables_paptrading(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    assert exchange.demo_enabled == [True]
    options = exchange.parameters["options"]
    assert options["defaultType"] == "swap"
    assert options["defaultSubType"] == "linear"


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


async def test_limit_order_sends_the_client_oid(factory: RecordingFactory) -> None:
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
    assert params["clientOrderId"] == BITGET_CLIENT_ORDER_ID
    assert "triggerPrice" not in params
    assert result.status is OrderStatus.OPEN


async def test_stop_order_sends_the_trigger_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP))

    _, arguments = exchange.calls[-1]
    params = arguments[-1]
    assert params["clientOrderId"] == BITGET_CLIENT_ORDER_ID
    assert params["triggerPrice"] == "29000"


@pytest.mark.parametrize("order_type", [OrderType.STOP, OrderType.STOP_LIMIT])
async def test_uta_rejects_generic_trigger_orders_before_submission(
    factory: RecordingFactory, order_type: OrderType
) -> None:
    adapter, exchange = await connected(factory, uta=True)

    with pytest.raises(UnsupportedOrderTypeError, match="Bitget UTA"):
        await adapter.place_order(make_order(order_type))

    assert not any(name == "create_order" for name, _ in exchange.calls)


async def test_classic_account_advertises_the_generic_trigger_types(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    assert {OrderType.STOP, OrderType.STOP_LIMIT} <= adapter.supported_order_types()


async def test_uta_account_does_not_advertise_generic_trigger_types(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory, uta=True)
    advertised = adapter.supported_order_types()

    assert OrderType.STOP not in advertised
    assert OrderType.STOP_LIMIT not in advertised
    assert OrderType.LIMIT in advertised


async def test_unconfigured_account_type_fails_closed_for_trigger_orders(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory, uta=None)

    with pytest.raises(PlatformError, match="account type is not configured"):
        await adapter.place_order(make_order(OrderType.STOP))

    assert not any(name == "create_order" for name, _ in exchange.calls)


async def test_unconfigured_account_type_still_allows_regular_orders(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory, uta=None)

    result = await adapter.place_order(make_order(OrderType.LIMIT))

    assert result.status is OrderStatus.OPEN


async def test_classic_listing_filters_by_client_order_id(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    await adapter._behavior._open_entries(
        exchange, trigger=True, client_order_id=BITGET_CLIENT_ORDER_ID
    )

    params = [entry for name, entry in exchange.calls if name == "fetch_open_orders"][-1]
    assert params["clientOrderId"] == BITGET_CLIENT_ORDER_ID


async def test_uta_listing_omits_the_client_order_filter(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory, uta=True)

    await adapter._behavior._open_entries(
        exchange, trigger=True, client_order_id=BITGET_CLIENT_ORDER_ID
    )

    params = [entry for name, entry in exchange.calls if name == "fetch_open_orders"][-1]
    assert "clientOrderId" not in params


async def test_stop_limit_order_sends_trigger_and_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = exchange.calls[-1]
    _, order_type, _, _, price, params = arguments
    assert (order_type, price) == ("limit", "30000.1")
    assert params["triggerPrice"] == "29000"


async def test_ioc_limit_forwards_time_in_force(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.LIMIT, time_in_force=TimeInForce.IOC))

    _, arguments = exchange.calls[-1]
    assert arguments[-1]["timeInForce"] == "IOC"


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


async def test_get_order_finds_a_plan_order_through_the_plan_listing(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.status is OrderStatus.OPEN
    plan_calls = [
        params
        for name, params in exchange.calls
        if name == "fetch_open_orders" and params.get("trigger")
    ]
    assert plan_calls


async def test_history_plan_query_omits_unsupported_type_parameter(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    await adapter._behavior._history_entries(
        exchange,
        trigger=True,
        symbol=BTC_USDT_SWAP.platform_symbol,
        since_ms=int(NOW.timestamp() * 1000),
    )

    history_calls = [
        params for name, params in exchange.calls if name == "fetch_canceled_and_closed_orders"
    ]
    assert history_calls
    assert history_calls[-1]["trigger"] is True
    assert "type" not in history_calls[-1]


async def test_cancel_regular_order_reads_back_cancelled(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))

    result = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert result.status is OrderStatus.CANCELLED
    cancel_calls = [arguments for name, arguments in exchange.calls if name == "cancel_order"]
    assert cancel_calls[-1][2].get("trigger") is not True


async def test_cancel_plan_order_uses_the_trigger_flag(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))

    result = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert result.status is OrderStatus.CANCELLED
    cancel_calls = [arguments for name, arguments in exchange.calls if name == "cancel_order"]
    assert cancel_calls[-1][2].get("trigger") is True


async def test_cancel_unknown_order_raises_not_found(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(OrderNotFoundError):
        await adapter.cancel_order(CLIENT_ORDER_ID)


# ---------------------------------------------------------------------------
# Recovery
# ---------------------------------------------------------------------------


async def test_recover_order_finds_the_submitted_order(
    factory: RecordingFactory,
) -> None:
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


async def test_open_orders_import_plan_stops_and_skip_venue_plans(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))
    # A venue owned position plan that this profile does not model.
    exchange.live["VENUE-TP"] = {
        "id": "VENUE-TP",
        "clientOrderId": None,
        "status": "open",
        "symbol": "BTC/USDT:USDT",
        "type": "market",
        "side": "sell",
        "price": None,
        "triggerPrice": "35000",
        "amount": "0.5",
        "filled": "0",
        "timestamp": int(NOW.timestamp() * 1000),
        "info": {"planType": "pos_profit", "planStatus": "not_trigger"},
        "_plan": True,
    }

    orders = await adapter.fetch_open_orders()

    assert set(orders) == {CLIENT_ORDER_ID}
    assert orders[CLIENT_ORDER_ID].order_type is OrderType.STOP


async def test_fills_join_through_the_order_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))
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
        }
    ]

    fills = await adapter.fetch_fills()

    assert set(fills) == {CLIENT_ORDER_ID}
    assert fills[CLIENT_ORDER_ID][0].platform_fill_id == "T-1"


async def test_positions_are_queried_per_product_type(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    await adapter.fetch_positions()

    product_types = [
        params.get("productType")
        for name, params in exchange.calls
        if name == "fetch_positions" and isinstance(params, Mapping)
    ]
    assert product_types == ["USDT-FUTURES", "USDC-FUTURES"]


# ---------------------------------------------------------------------------
# Position protection (owned pos_profit/pos_loss TPSL plan orders)
# ---------------------------------------------------------------------------


def make_position(**overrides: Any) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": "pos-1",
        "symbol": "BTC/USDT:USDT",
        "contracts": 0.5,
        "side": "long",
        "hedged": False,
        "contractSize": 1,
        "entryPrice": 30000.0,
        "timestamp": int(NOW.timestamp() * 1000),
        "info": {"posMode": "one_way_mode", "holdSide": "long"},
        "_productType": "USDT-FUTURES",
    }
    entry.update(overrides)
    return entry


def tpsl_placements(exchange: FakeBitgetExchange) -> list[dict[str, Any]]:
    return [request for name, request in exchange.calls if name == "place_pos_tpsl"]


async def test_modify_places_owned_tpsl_plan_orders(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        "pos-1",
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    placements = tpsl_placements(exchange)
    assert len(placements) == 1
    request = placements[0]
    assert request["symbol"] == "BTCUSDT"
    assert request["productType"] == "USDT-FUTURES"
    assert request["marginCoin"] == "USDT"
    assert request["holdSide"] == "buy"
    assert request["stopSurplusTriggerPrice"] == "35000"
    assert request["stopLossTriggerPrice"] == "28000"
    for key in ("stopSurplusClientOid", "stopLossClientOid"):
        client_oid = request[key]
        assert isinstance(client_oid, str)
        assert client_oid.startswith("ute")
        assert len(client_oid) <= 32
    assert request["stopSurplusClientOid"] != request["stopLossClientOid"]
    # Whole position at market on trigger: no size or execute price.
    assert "stopSurplusSize" not in request
    assert "stopLossSize" not in request
    assert "stopSurplusExecutePrice" not in request
    assert "stopLossExecutePrice" not in request


async def test_get_reads_back_the_placed_protection(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        "pos-1",
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    result = await adapter.get_position_tpsl(BTC_USDT_SWAP, "pos-1")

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
        "pos-1",
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    first_ids = {entry["info"]["clientOid"] for entry in exchange.live.values()}
    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        "pos-1",
        take_profit=TpSlAttachment(trigger_price=Decimal("36000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    cancelled = [
        args[2]
        for name, args in exchange.calls
        if name == "cancel_order"
        and isinstance(args, tuple)
        and len(args) == 3
        and isinstance(args[2], Mapping)
    ]
    assert len(cancelled) == 2
    assert all(params.get("planType") in ("pos_profit", "pos_loss") for params in cancelled)
    assert all(params.get("trigger") is True for params in cancelled)
    assert len(tpsl_placements(exchange)) == 2
    assert {entry["info"]["clientOid"] for entry in exchange.live.values()} != first_ids


async def test_clear_take_profit_keeps_the_stop_loss(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        "pos-1",
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    await adapter.clear_position_tpsl(BTC_USDT_SWAP, "pos-1", take_profit=True)

    placements = tpsl_placements(exchange)
    assert len(placements) == 2
    kept = placements[1]
    assert "stopLossTriggerPrice" in kept
    assert "stopSurplusTriggerPrice" not in kept
    assert "stopSurplusClientOid" not in kept

    result = await adapter.get_position_tpsl(BTC_USDT_SWAP, "pos-1")
    assert result is not None
    take_profit, stop_loss = result
    assert take_profit is None
    assert stop_loss is not None and stop_loss.trigger_price == Decimal("28000")


async def test_short_position_uses_the_sell_hold_side(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position(side="short")]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        "pos-1",
        take_profit=TpSlAttachment(trigger_price=Decimal("28000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("32000")),
    )

    request = tpsl_placements(exchange)[0]
    assert request["holdSide"] == "sell"


async def test_modify_on_a_flat_position_clears_owned_and_raises(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    with pytest.raises(OrderNotFoundError):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            "pos-missing",
            stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
        )
    assert tpsl_placements(exchange) == []


async def test_hedged_position_uses_the_long_hold_side(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position(hedged=True, side="long", info={"posMode": "hedge_mode"})]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        "pos-1",
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    assert tpsl_placements(exchange)[0]["holdSide"] == "long"


async def test_limit_execution_price_is_rejected_before_any_venue_call(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    with pytest.raises(ValueError, match="market execution on trigger"):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            "pos-1",
            stop_loss=TpSlAttachment(trigger_price=Decimal("28000"), limit_price=Decimal("27900")),
        )
    assert tpsl_placements(exchange) == []


# ---------------------------------------------------------------------------
# UTA derived position identity
# ---------------------------------------------------------------------------

CREATED_MS = 1_796_386_476_789
DERIVED_POSITION_ID = f"BTC/USDT:USDT:long:{CREATED_MS}"


def make_uta_position(**overrides: Any) -> dict[str, Any]:
    entry = make_position(
        id=None,
        info={
            "posMode": "one_way_mode",
            "holdSide": "long",
            "posSide": "long",
            "createdTime": str(CREATED_MS),
        },
    )
    entry.update(overrides)
    return entry


async def test_fetch_positions_derives_the_leg_id_for_uta_entries(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_uta_position()]

    positions = await adapter.fetch_positions()

    assert [position.position_id for position in positions] == [DERIVED_POSITION_ID]


async def test_modify_position_tpsl_matches_the_derived_leg_id(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory, uta=True)
    exchange.positions = [make_uta_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        DERIVED_POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
        trigger_basis=TrailingBasis.MARK,
    )

    placements = [request for name, request in exchange.calls if name == "place_uta_strategy"]
    assert len(placements) == 1
    assert tpsl_placements(exchange) == []
    assert placements[0]["category"] == "USDT-FUTURES"
    assert placements[0]["type"] == "tpsl"
    assert placements[0]["tpslMode"] == "full"
    assert placements[0]["side"] == "sell"
    assert placements[0]["posSide"] == "long"
    assert placements[0]["reduceOnly"] == "yes"
    assert placements[0]["stopLoss"] == "28000"
    assert placements[0]["slTriggerBy"] == "mark"
    assert placements[0]["slOrderType"] == "market"


async def test_uta_position_protection_reads_and_clears_strategy_order(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory, uta=True)
    exchange.positions = [make_uta_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        DERIVED_POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
        trigger_basis=TrailingBasis.MARK,
    )
    current = await adapter.get_position_tpsl(BTC_USDT_SWAP, DERIVED_POSITION_ID)
    assert current == (
        TpSlAttachment(trigger_price=Decimal("35000")),
        TpSlAttachment(trigger_price=Decimal("28000")),
    )

    await adapter.clear_position_tpsl(BTC_USDT_SWAP, DERIVED_POSITION_ID, stop_loss=True)
    remaining = await adapter.get_position_tpsl(BTC_USDT_SWAP, DERIVED_POSITION_ID)
    assert remaining == (TpSlAttachment(trigger_price=Decimal("35000")), None)
    cancel_calls = [args[2] for name, args in exchange.calls if name == "cancel_order"]
    assert cancel_calls[-1] == {"trigger": True}


async def test_modify_position_tpsl_rejects_a_stale_lifetime_id(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_uta_position()]

    with pytest.raises(OrderNotFoundError):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            "BTC/USDT:USDT:long:1",
            stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
        )
    assert tpsl_placements(exchange) == []
