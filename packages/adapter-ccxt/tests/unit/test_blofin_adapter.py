"""BloFin linear swap adapter wiring against a scripted demo venue.

The fake reproduces the shape the adapter depends on: three order spaces
(regular ``orderId``, algo ``algoId`` reached through ``params.trigger``
listings, and TPSL ``tpslId``), ``clientOrderId`` echoing verbatim on every
row, algo orders readable only through listings (``fetch_order`` raises
``OrderNotFound`` for them), fills carrying ``orderId`` but no client id,
positions reporting ``positionId``/``createTime`` in ``info`` only, and
balance rows under ``info.data.details``.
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
from unified_trading_execution.ccxt.orders import (
    from_blofin_client_order_id,
    to_blofin_client_order_id,
)
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.errors import OrderNotFoundError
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
VENUE_CLIENT_ID = to_blofin_client_order_id(CLIENT_ORDER_ID)
NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
OPENED_MS = 1_796_500_000_000
INSTRUMENT_ID = "BTC-USDT"
SYMBOL = "BTC/USDT:USDT"
POSITION_ID = "1000000000001"

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=Decimal("0.001"),
    platform_symbol=SYMBOL,
)

BLOFIN_KEY = ExchangeProfileKey("blofin", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)

BLOFIN_MARKET: dict[str, Any] = {
    "id": INSTRUMENT_ID,
    "symbol": SYMBOL,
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
    "contractSize": 0.001,
    "linear": True,
    "inverse": False,
    "expiry": None,
    "precision": {"amount": 0.1, "price": 0.1},
    "limits": {"amount": {"min": 0.1, "max": None}, "price": {"min": None, "max": None}},
}

_LIMIT_TYPES = frozenset({"limit", "ioc", "fok", "post_only"})


def public(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in entry.items() if not key.startswith("_")}


def _unified_from_raw(row: Mapping[str, Any]) -> dict[str, Any]:
    """Convert one raw venue order row into the unified shape ccxt emits."""
    order_type = row.get("orderType")
    unified_type = "limit" if order_type in _LIMIT_TYPES else order_type
    state = row.get("state")
    status = "open"
    if state in ("filled", "effective"):
        status = "closed"
    elif state in ("canceled", "order_failed"):
        status = "canceled"
    order_price = row.get("orderPrice")
    price = row.get("price")
    if order_price == "-1":
        price = None
    elif order_price not in (None, ""):
        price = order_price
    if order_type == "market":
        price = None
    elif order_type in ("ioc", "fok", "post_only"):
        unified_type = "limit"
    timestamp = row.get("createTime")
    updated = row.get("updateTime")
    client_order_id = row.get("clientOrderId")
    return {
        "id": row.get("tpslId") or row.get("orderId") or row.get("algoId"),
        "clientOrderId": client_order_id if client_order_id else None,
        "symbol": SYMBOL,
        "type": unified_type,
        "side": row.get("side"),
        "price": price,
        "triggerPrice": (
            float(row["triggerPrice"]) if row.get("triggerPrice") not in (None, "") else None
        ),
        "amount": row.get("size"),
        "filled": row.get("filledSize", "0"),
        "remaining": None,
        "status": status,
        "timestamp": int(timestamp) if timestamp else None,
        "lastTradeTimestamp": None,
        "lastUpdateTimestamp": int(updated) if updated else None,
        "timeInForce": "IOC" if order_type == "ioc" else ("FOK" if order_type == "fok" else "GTC"),
        "postOnly": order_type == "post_only",
        "reduceOnly": str(row.get("reduceOnly")).lower() == "true",
        "info": dict(row),
    }


def _raw_order(
    space: str,
    order_type: str,
    side: str,
    amount: Any,
    price: Any,
    params: Mapping[str, Any],
    *,
    sequence: int,
) -> dict[str, Any]:
    """Build one raw venue row in the space ``create_order`` routed to."""
    timestamp = str(int(datetime.now(UTC).timestamp() * 1000))
    venue_id = f"{space[:3].upper()}-{sequence:010d}"
    row: dict[str, Any] = {
        "instType": "SWAP",
        "instId": INSTRUMENT_ID,
        "clientOrderId": params.get("clientOrderId") or "",
        "positionId": "",
        "positionSide": "net",
        "marginMode": "cross",
        "side": side,
        "orderType": order_type,
        "size": str(amount),
        "filledSize": "0",
        "price": "0" if order_type == "market" else str(price or "0"),
        "averagePrice": "0",
        "state": "live",
        "leverage": "3",
        "triggerPrice": None,
        "triggerPriceType": params.get("triggerPriceType") or "last",
        "orderPrice": None,
        "actualSize": "",
        "actualSide": "",
        "sourceOrderId": "",
        "slTriggerPrice": None,
        "tpTriggerPrice": None,
        "slOrderPrice": None,
        "tpOrderPrice": None,
        "slTriggerPriceType": None,
        "tpTriggerPriceType": None,
        "reduceOnly": "true" if params.get("reduceOnly") else "false",
        "fee": "0",
        "pnl": "0",
        "createTime": timestamp,
        "updateTime": timestamp,
    }
    if space == "algo":
        row["algoId"] = venue_id
        row["tpslId"] = venue_id
        trigger_price = (
            params.get("triggerPrice")
            or params.get("stopLossPrice")
            or params.get("takeProfitPrice")
        )
        row["triggerPrice"] = str(trigger_price) if trigger_price is not None else None
        row["orderPrice"] = "-1" if order_type == "market" or price is None else str(price)
        if params.get("stopLossPrice") is not None or params.get("takeProfitPrice") is not None:
            row["reduceOnly"] = "true"
    elif space == "tpsl":
        row["tpslId"] = venue_id
        row["orderPrice"] = "-1"
        if params.get("stopLossPrice") is not None:
            row["slTriggerPrice"] = str(params["stopLossPrice"])
            row["slOrderPrice"] = "-1"
        if params.get("takeProfitPrice") is not None:
            row["tpTriggerPrice"] = str(params["takeProfitPrice"])
            row["tpOrderPrice"] = "-1"
    else:
        row["orderId"] = venue_id
        if order_type == "trigger":
            row["orderType"] = "market" if price is None else "limit"
    return row


class FakeBlofinExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.markets = {SYMBOL: dict(BLOFIN_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.sandbox: list[bool] = []
        self.regular: dict[str, dict[str, Any]] = {}
        self.regular_done: list[dict[str, Any]] = []
        self.algo: dict[str, dict[str, Any]] = {}
        self.algo_done: list[dict[str, Any]] = []
        self.tpsl: dict[str, dict[str, Any]] = {}
        self.tpsl_done: list[dict[str, Any]] = []
        self.positions: list[Mapping[str, Any]] = []
        self.trades: list[Mapping[str, Any]] = []
        self._sequence = 0

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", None))

    async def close(self) -> None:
        self.calls.append(("close", None))

    def set_sandbox_mode(self, enabled: bool) -> None:
        self.sandbox.append(enabled)
        self.calls.append(("set_sandbox_mode", enabled))

    def amount_to_precision(self, symbol: str, amount: Any) -> str:
        return str(amount)

    def price_to_precision(self, symbol: str, price: Any) -> str:
        return str(price)

    def market(self, symbol: str) -> dict[str, Any]:
        return self.markets[symbol]

    def parse_orders(
        self,
        orders: Any = None,
        market: Any = None,
        since: Any = None,
        limit: Any = None,
        params: Any = None,
    ) -> Any:
        rows = orders if isinstance(orders, list) else []
        return [_unified_from_raw(row) for row in rows if isinstance(row, Mapping)]

    async def fetch_balance(self) -> Any:
        self.calls.append(("fetch_balance", None))
        return {
            "free": {"USDT": 1000.0},
            "used": {"USDT": 0.0},
            "total": {"USDT": 1000.0},
            "info": {
                "code": "0",
                "msg": "success",
                "data": {
                    "ts": "1796500000000",
                    "totalEquity": "1000",
                    "isolatedEquity": "0",
                    "details": [
                        {
                            "currency": "USDT",
                            "equity": "1000",
                            "balance": "1000",
                            "available": "1000",
                            "availableEquity": "1000",
                            "frozen": "0",
                            "orderFrozen": "0",
                            "ts": "1796500000000",
                        }
                    ],
                },
            },
        }

    async def fetch_positions(self, symbols: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_positions", params))
        return [dict(position) for position in self.positions]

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

    async def create_order(
        self, symbol: Any, order_type: Any, side: Any, amount: Any, price: Any, params: Any
    ) -> Any:
        params = params or {}
        self.calls.append(("create_order", (symbol, order_type, side, amount, price, params)))
        self._sequence += 1
        has_sl = params.get("stopLossPrice") is not None
        has_tp = params.get("takeProfitPrice") is not None
        trigger_price = (
            params.get("triggerPrice")
            or params.get("stopLossPrice")
            or params.get("takeProfitPrice")
        )
        if has_sl and has_tp:
            space = "tpsl"
        elif trigger_price is not None:
            space = "algo"
        else:
            space = "regular"
        venue_type = order_type if order_type in ("limit", "market", "ioc", "fok") else "limit"
        if space == "algo":
            venue_type = "trigger"
        raw = _raw_order(
            space, venue_type, str(side), amount, price, params, sequence=self._sequence
        )
        if space == "algo":
            entry = _unified_from_raw(raw)
            self.algo[raw["algoId"]] = entry
        elif space == "tpsl":
            entry = _unified_from_raw(raw)
            self.tpsl[raw["tpslId"]] = entry
        else:
            entry = _unified_from_raw(raw)
            self.regular[raw["orderId"]] = entry
        return public(entry)

    async def fetch_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_order", (order_id, symbol)))
        for entry in (*self.regular.values(), *self.regular_done):
            if entry.get("id") == order_id:
                return public(entry)
        raise ccxt_errors.OrderNotFound(str(order_id))

    def _pending(self, params: Any) -> dict[str, dict[str, Any]]:
        params = params or {}
        if params.get("tpsl") or params.get("TPSL"):
            return self.tpsl
        if params.get("trigger") or params.get("stop"):
            return self.algo
        return self.regular

    def _closed(self, params: Any) -> list[dict[str, Any]]:
        params = params or {}
        if params.get("tpsl") or params.get("TPSL") or params.get("trigger") or params.get("stop"):
            return self.tpsl_done
        return self.regular_done

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_open_orders", (symbol, since, limit, params)))
        source = self._pending(params)
        return [
            public(entry)
            for entry in source.values()
            if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_closed_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_closed_orders", (symbol, since, limit, params)))
        return [
            public(entry)
            for entry in self._closed(params)
            if symbol is None or entry.get("symbol") == symbol
        ]

    async def privateGetTradeOrdersAlgoHistory(self, params: Any = None) -> Any:
        self.calls.append(("privateGetTradeOrdersAlgoHistory", params))
        rows = [entry["info"] for entry in self.algo_done]
        return {"code": "0", "msg": "success", "data": rows}

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", (symbol, since, limit)))
        return [
            dict(trade)
            for trade in self.trades
            if (symbol is None or trade.get("symbol") == symbol)
            and (since is None or int(trade.get("timestamp") or 0) >= since)
        ][: limit or len(self.trades)]

    async def cancel_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        params = params or {}
        self.calls.append(("cancel_order", (order_id, symbol, params)))
        if params.get("tpsl") or params.get("TPSL"):
            source, done = self.tpsl, self.tpsl_done
        elif params.get("trigger") or params.get("stop"):
            source, done = self.algo, self.algo_done
        else:
            source, done = self.regular, self.regular_done
        entry = source.pop(str(order_id), None)
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        info = dict(entry["info"])
        info["state"] = "canceled"
        entry["info"] = info
        entry["status"] = "canceled"
        done.append(entry)
        return public(entry)

    async def watch_balance(self, params: Any = None) -> Any:
        return {}

    async def watch_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        return []

    async def watch_positions(
        self, symbols: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        return []

    async def watch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        return []


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeBlofinExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeBlofinExchange:
        instance = FakeBlofinExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: Any) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=BLOFIN_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )


async def connected(
    factory: RecordingFactory, *capabilities: Any
) -> tuple[CcxtAdapter, FakeBlofinExchange]:
    config = CcxtConfig(
        "blofin",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.DEMO,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry(*capabilities))
    await adapter.connect()
    return adapter, factory.instances[0]


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "blofin", recording)
    return recording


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


def make_position(**overrides: Any) -> dict[str, Any]:
    info: dict[str, Any] = {
        "instType": "SWAP",
        "instId": INSTRUMENT_ID,
        "marginMode": "cross",
        "positionId": POSITION_ID,
        "positionSide": "net",
        "positions": "0.1",
        "availablePositions": "0.1",
        "averagePrice": "30000",
        "unrealizedPnl": "0",
        "unrealizedPnlRatio": "0",
        "leverage": "3",
        "liquidationPrice": "",
        "breakEvenPrice": "30000",
        "markPrice": "30000",
        "initialMargin": "10",
        "margin": "",
        "marginRatio": "1000",
        "maintenanceMargin": "0.1",
        "adl": "1",
        "createTime": str(OPENED_MS),
        "updateTime": str(OPENED_MS),
    }
    entry: dict[str, Any] = {
        "id": None,
        "symbol": SYMBOL,
        "timestamp": OPENED_MS,
        "datetime": "2026-12-10T12:00:00.000Z",
        "lastUpdateTimestamp": OPENED_MS,
        "contracts": 0.1,
        "side": "long",
        "entryPrice": 30000.0,
        "notional": 3000.0,
        "liquidationPrice": None,
        "leverage": 3,
        "marginMode": "cross",
        "initialMargin": 10.0,
        "maintenanceMargin": 0.1,
        "unrealizedPnl": 0.0,
        "realizedPnl": 0.0,
        "percentage": None,
        "contractSize": 0.001,
        "info": info,
    }
    for key, value in overrides.items():
        if key in info:
            info[key] = value
        else:
            entry[key] = value
    return entry


def is_protection(entry: Mapping[str, Any]) -> bool:
    info = entry.get("info")
    client_id = entry.get("clientOrderId")
    if client_id is None and isinstance(info, Mapping):
        client_id = info.get("clientOrderId")
    return isinstance(client_id, str) and client_id.startswith("ute")


def protection_placements(exchange: FakeBlofinExchange) -> list[dict[str, Any]]:
    placements = []
    for name, arguments in exchange.calls:
        if name != "create_order" or not isinstance(arguments, tuple) or len(arguments) != 6:
            continue
        params = arguments[-1]
        if isinstance(params, Mapping) and (
            isinstance(params.get("clientOrderId"), str)
            and params["clientOrderId"].startswith("ute")
        ):
            placements.append(dict(params))
    return placements


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------


async def test_demo_environment_uses_set_sandbox_mode(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    assert exchange.sandbox == [True]


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


async def test_limit_order_sends_the_hex_client_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    result = await adapter.place_order(make_order(OrderType.LIMIT))

    _, arguments = exchange.calls[-1]
    symbol, order_type, side, amount, price, params = arguments
    assert (symbol, order_type, side, amount, price) == (
        SYMBOL,
        "limit",
        "buy",
        "0.5",
        "30000.1",
    )
    assert params["clientOrderId"] == VENUE_CLIENT_ID
    assert len(VENUE_CLIENT_ID) == 32
    assert result.status is OrderStatus.OPEN


async def test_market_order_omits_the_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET))

    _, arguments = exchange.calls[-1]
    assert arguments[1] == "market"
    assert arguments[4] is None


async def test_limit_ioc_and_fok_use_the_venue_order_types(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.LIMIT, time_in_force=TimeInForce.IOC))
    await adapter.place_order(make_order(OrderType.LIMIT, time_in_force=TimeInForce.FOK))

    creates = [arguments for name, arguments in exchange.calls if name == "create_order"]
    assert creates[0][1] == "ioc"
    assert creates[1][1] == "fok"


async def test_stop_order_routes_to_the_algo_space(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    placed = await adapter.place_order(make_order(OrderType.STOP))

    _, arguments = exchange.calls[-1]
    order_type, price, params = arguments[1], arguments[4], arguments[-1]
    assert (order_type, price) == ("market", None)
    assert params["triggerPrice"] == "31000"
    assert placed.platform_order_id is not None
    assert placed.platform_order_id in exchange.algo


async def test_stop_limit_carries_the_resting_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = exchange.calls[-1]
    order_type, price, params = arguments[1], arguments[4], arguments[-1]
    assert (order_type, price) == ("limit", "30000.1")
    assert params["triggerPrice"] == "31000"


async def test_client_id_round_trips_through_the_order_id_echo(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    result = await adapter.place_order(make_order(OrderType.LIMIT))

    assert result.platform_order_id is not None
    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)
    assert found is not None
    assert found.platform_order_id == result.platform_order_id


# ---------------------------------------------------------------------------
# Lookup, cancel, recovery
# ---------------------------------------------------------------------------


async def test_cancel_order_reads_back_through_fetch_order(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    assert ("cancel_order", (placed.platform_order_id, SYMBOL, {})) in exchange.calls


async def test_cancel_trigger_uses_the_algo_cancel_route(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.STOP))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    assert cancelled.platform_order_id == placed.platform_order_id
    assert ("cancel_order", (placed.platform_order_id, SYMBOL, {"trigger": True})) in exchange.calls
    assert any(name == "privateGetTradeOrdersAlgoHistory" for name, _ in exchange.calls)


async def test_repeat_cancel_of_cancelled_trigger_is_idempotent(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.STOP))
    assert placed.platform_order_id is not None

    first = await adapter.cancel_order(CLIENT_ORDER_ID)
    second = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert first.status is OrderStatus.CANCELLED
    assert second.status is OrderStatus.CANCELLED
    venue_cancels = [arguments for name, arguments in exchange.calls if name == "cancel_order"]
    assert venue_cancels == [(placed.platform_order_id, SYMBOL, {"trigger": True})]


async def test_get_order_by_client_id_scans_open_then_history(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))

    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)
    assert found is not None
    assert found.platform_order_id == placed.platform_order_id

    await adapter.cancel_order(CLIENT_ORDER_ID)
    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)
    assert found is not None
    assert found.status is OrderStatus.CANCELLED


async def test_get_trigger_order_by_client_id_lists_the_algo_space(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.STOP))
    assert placed.platform_order_id is not None

    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert found is not None
    assert found.platform_order_id == placed.platform_order_id
    assert any(
        name == "fetch_open_orders"
        and isinstance(arguments, tuple)
        and arguments[3] == {"trigger": True}
        for name, arguments in exchange.calls
    )


async def test_recover_order_reports_absent_when_nothing_matches(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    resolution = await adapter.recover_order(recovery_context(submitted_at=NOW))

    assert resolution.kind is OrderResolutionKind.ABSENT


async def test_recover_order_finds_the_placed_order(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))

    resolution = await adapter.recover_order(recovery_context(submitted_at=NOW))

    assert resolution.kind is OrderResolutionKind.FOUND
    assert resolution.result is not None
    assert resolution.result.platform_order_id == placed.platform_order_id


# ---------------------------------------------------------------------------
# Fills
# ---------------------------------------------------------------------------

FILL_MS = int(NOW.timestamp() * 1000)


def fill_row(order_id: str, **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "id": "TRD-1",
        "symbol": SYMBOL,
        "order": order_id,
        "type": "limit",
        "side": "buy",
        "takerOrMaker": "taker",
        "price": 30000.0,
        "amount": 0.5,
        "cost": 15000.0,
        "timestamp": FILL_MS,
        "datetime": "2026-12-10T12:00:00.000Z",
        "fee": {"cost": 7.5, "currency": "USDT"},
        "info": {"tradeId": "TRD-1", "orderId": order_id, "fillPrice": "30000", "ts": str(FILL_MS)},
    }
    for key, value in overrides.items():
        if key == "info":
            row["info"].update(value)
        else:
            row[key] = value
    return row


async def test_fetch_fills_joins_trades_to_the_client_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None
    exchange.trades.append(fill_row(placed.platform_order_id))

    fills = await adapter.fetch_fills(since=NOW)

    assert len(fills) == 1
    key = next(iter(fills))
    assert key == CLIENT_ORDER_ID


async def test_fetch_fills_joins_an_algo_fill_through_the_algo_listing(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.STOP))
    assert placed.platform_order_id is not None
    exchange.trades.append(fill_row(placed.platform_order_id, side="buy"))

    fills = await adapter.fetch_fills(since=NOW)

    assert len(fills) == 1
    key = next(iter(fills))
    assert key == CLIENT_ORDER_ID


async def test_fetch_fills_joins_a_fired_trigger_through_algo_client_order_id(
    factory: RecordingFactory,
) -> None:
    """A fired algo spawns a child order carrying ``algoClientOrderId``.

    The child's own ``clientOrderId`` is empty, so the fill's ``orderId``
    joins through the child's ``info.algoClientOrderId`` back to the parent
    trigger's client id.
    """
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.STOP))
    algo_id = placed.platform_order_id
    assert algo_id is not None

    # The venue fires the trigger: the algo row lands in history as
    # ``effective`` and a spawned regular child order carries the parent
    # client id in ``algoClientOrderId`` plus the ``algoId`` backlink.
    entry = exchange.algo.pop(algo_id)
    info = dict(entry["info"])
    info["state"] = "effective"
    entry["info"] = info
    entry["status"] = "closed"
    exchange.algo_done.append(entry)

    child_raw = _raw_order(
        "regular", "market", "sell", "0.1", None, {"reduceOnly": True}, sequence=999
    )
    child_raw["clientOrderId"] = ""
    child_raw["algoClientOrderId"] = VENUE_CLIENT_ID
    child_raw["algoId"] = algo_id
    child_raw["state"] = "filled"
    child_raw["filledSize"] = "0.1"
    exchange.regular_done.append(_unified_from_raw(child_raw))
    child_id = child_raw["orderId"]
    exchange.trades.append(fill_row(child_id, side="sell"))

    fills = await adapter.fetch_fills(since=NOW)

    assert len(fills) == 1
    key = next(iter(fills))
    assert key == CLIENT_ORDER_ID


# ---------------------------------------------------------------------------
# Balance normalization
# ---------------------------------------------------------------------------


async def test_fetch_balance_rebuilds_margin_basis_maps(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    balances = await adapter.fetch_balances()

    usdt = balances.get("USDT")
    assert usdt is not None
    assert Decimal(str(usdt.free)) == Decimal("1000")
    assert Decimal(str(usdt.used)) == Decimal("0")
    assert Decimal(str(usdt.total)) == Decimal("1000")


async def test_balance_stream_entry_rebuilds_from_the_details_row(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    entry = {
        "free": {"USDT": 900.0},
        "used": {"USDT": 0.0},
        "total": {"USDT": 900.0},
        "info": {
            "data": {
                "ts": "1796500000000",
                "details": [
                    {
                        "currency": "USDT",
                        "equity": "1000",
                        "available": "950",
                        "availableEquity": "950",
                        "frozen": "50",
                    }
                ],
            }
        },
    }

    normalized = adapter._behavior.normalize_balance_entry(entry)

    assert normalized == {
        "free": {"USDT": "950"},
        "used": {"USDT": "50"},
        "total": {"USDT": "1000"},
    }


async def test_balance_stream_entry_without_details_is_empty(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    normalized = adapter._behavior.normalize_balance_entry({"info": {"data": {}}})

    assert normalized == {"free": {}, "used": {}, "total": {}}


async def test_stream_channels_cover_orders_algo_without_fills_or_positions(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    assert adapter._behavior.supports_fill_stream() is False
    assert adapter._behavior.supports_position_stream() is False
    names = [channel.name for channel in adapter._stream_channels(exchange)]
    assert names == ["balance", "orders", "orders_algo"]


# ---------------------------------------------------------------------------
# Position identity
# ---------------------------------------------------------------------------


async def test_position_identity_comes_from_the_raw_row(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    positions = await adapter.fetch_positions()

    assert len(positions) == 1
    position = positions[0]
    assert position.position_id == POSITION_ID
    assert position.opened_at == datetime.fromtimestamp(OPENED_MS / 1000, tz=UTC)
    assert position.quantity == Decimal("0.1")


# ---------------------------------------------------------------------------
# Position protection
# ---------------------------------------------------------------------------


async def test_protection_places_owned_reduce_only_trigger_legs(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    placements = protection_placements(exchange)
    assert len(placements) == 1
    params = placements[0]
    assert params["stopLossPrice"] == "28000"
    assert params["reduceOnly"] is True
    assert params["clientOrderId"].startswith("ute")

    read = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is None
    assert read[1] is not None and read[1].trigger_price == Decimal("28000")
    assert await adapter.fetch_open_orders() == {}


async def test_protection_reprice_replaces_the_leg(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("27000")),
    )

    placements = protection_placements(exchange)
    assert len(placements) == 2
    assert placements[0]["clientOrderId"] != placements[1]["clientOrderId"]
    read = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)
    assert read is not None
    assert read[1] is not None and read[1].trigger_price == Decimal("27000")


async def test_clear_protection_side_keeps_the_other(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, stop_loss=True)

    read = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("35000")
    assert read[1] is None


async def test_clear_protection_on_flat_position_cancels_everything(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    exchange.positions = [make_position(positions="0", contracts=0.0, side=None)]
    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, stop_loss=True)

    assert not [entry for entry in exchange.algo.values() if is_protection(entry)]
    assert await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID) is None


async def test_missing_position_raises_not_found(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(OrderNotFoundError):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            POSITION_ID,
            stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
        )


# ---------------------------------------------------------------------------
# Codec helpers
# ---------------------------------------------------------------------------


def test_blofin_client_id_codec_round_trips() -> None:
    venue = to_blofin_client_order_id(CLIENT_ORDER_ID)
    assert len(venue) == 32
    assert from_blofin_client_order_id(venue) == CLIENT_ORDER_ID
    assert from_blofin_client_order_id("ute0123456789abcdef0t01234567") == (
        "ute0123456789abcdef0t01234567"
    )
