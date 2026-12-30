"""Aster linear swap adapter wiring against a scripted testnet venue.

The fake reproduces the shape the adapter depends on, all verified on the
asterdex testnet: Binance futures style order rows where ``clientOrderId``
is a plain string echoed verbatim and trigger orders (``STOP_MARKET`` /
``TAKE_PROFIT_MARKET`` via ``stopLossPrice`` / ``takeProfitPrice``) rest in
the same order space as regular orders; positions with ``positionSide``
``BOTH`` and no venue id, so identity is ``<symbol>:<side>``; and a balance
row carrying ``balance`` / ``availableBalance`` but no ``locked`` field.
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
from unified_trading_execution.ccxt.protection import (
    aster_is_protection_id,
    aster_protection_client_order_ids,
    parse_aster_protection_entry,
)
from unified_trading_execution.errors import (
    InvalidOrderError,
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
    OrderRecoveryContext,
    OrderResolutionKind,
    OrderSubmissionIntent,
    OrderSubmissionState,
    TpSlAttachment,
    UnifiedOrder,
)

CLIENT_ORDER_ID = "6d1b345e-2821-40e2-ad83-4ecb18a06876"
NOW = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
SYMBOL = "BTC/USDT:USDT"
MARKET_ID = "BTCUSDT"
POSITION_ID = f"{SYMBOL}:long"

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=Decimal("1"),
    platform_symbol=SYMBOL,
)

ASTER_KEY = ExchangeProfileKey("aster", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)

ASTER_MARKET: dict[str, Any] = {
    "id": MARKET_ID,
    "symbol": SYMBOL,
    "base": "BTC",
    "quote": "USDT",
    "settle": "USDT",
    "settleId": "USDT",
    "baseId": "BTC",
    "quoteId": "USDT",
    "type": "swap",
    "spot": False,
    "swap": True,
    "future": False,
    "active": True,
    "contract": True,
    "contractSize": 1.0,
    "linear": True,
    "inverse": False,
    "expiry": None,
    "precision": {"amount": 0.0001, "price": 0.1},
    "limits": {"amount": {"min": 0.0001, "max": None}, "price": {"min": None, "max": None}},
    "info": {"symbol": MARKET_ID, "status": "TRADING", "contractType": "PERPETUAL"},
}


def _unified_order(
    order_id: str,
    *,
    client_order_id: str | None,
    order_type: str,
    orig_type: str,
    side: str,
    amount: float,
    price: float | None,
    status: str,
    stop_price: float = 0.0,
    reduce_only: bool = False,
    working_type: str = "CONTRACT_PRICE",
    filled: float = 0.0,
    average: float | None = None,
) -> dict[str, Any]:
    """Build one unified order row in the shape ccxt aster emits."""
    info: dict[str, Any] = {
        "orderId": int(order_id),
        "symbol": MARKET_ID,
        "status": {"open": "NEW", "canceled": "CANCELED", "filled": "FILLED"}[status],
        "clientOrderId": client_order_id or "",
        "price": "0" if price is None else f"{price:.2f}",
        "avgPrice": "0.00000" if average is None else f"{average:.5f}",
        "origQty": f"{amount:.4f}",
        "executedQty": f"{filled:.4f}",
        "cumQty": f"{filled:.4f}",
        "timeInForce": "GTC",
        "type": orig_type,
        "origType": orig_type,
        "reduceOnly": reduce_only,
        "closePosition": False,
        "side": side.upper(),
        "positionSide": "BOTH",
        "stopPrice": f"{stop_price:.2f}",
        "workingType": working_type,
        "priceProtect": False,
        "updateTime": int(NOW.timestamp() * 1000),
        "time": int(NOW.timestamp() * 1000),
        "newChainData": {"hash": "0x" + "00" * 32},
    }
    return {
        "id": order_id,
        "clientOrderId": client_order_id,
        "symbol": SYMBOL,
        "type": order_type,
        "timeInForce": "GTC",
        "postOnly": None,
        "side": side,
        "price": price,
        "stopPrice": stop_price or None,
        "triggerPrice": stop_price or None,
        "amount": amount,
        "cost": None,
        "average": average,
        "filled": filled,
        "remaining": amount - filled,
        "status": status,
        "fee": None,
        "trades": [],
        "fees": [],
        "reduceOnly": reduce_only or None,
        "timestamp": int(NOW.timestamp() * 1000),
        "lastTradeTimestamp": None,
        "lastUpdateTimestamp": int(NOW.timestamp() * 1000),
        "info": info,
    }


def _orig_type(order_type: str, params: Mapping[str, Any]) -> str:
    """Mirror the venue's type derivation for the params the fake accepts."""
    if params.get("stopLossPrice") is not None:
        return "STOP_MARKET"
    if params.get("takeProfitPrice") is not None:
        return "TAKE_PROFIT_MARKET"
    if params.get("triggerPrice") is not None or params.get("stopPrice") is not None:
        return "STOP_MARKET" if order_type == "market" else "STOP"
    return order_type.upper()


class FakeAsterExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.urls = {
            "api": {
                "fapiPublic": "https://fapi.asterdex.com/fapi",
                "fapiPrivate": "https://fapi.asterdex.com/fapi",
                "sapiPublic": "https://sapi.asterdex.com/api",
                "sapiPrivate": "https://sapi.asterdex.com/api",
                "ws": {
                    "public": {
                        "spot": "wss://sstream.asterdex.com/stream",
                        "swap": "wss://fstream.asterdex.com/stream",
                    },
                    "private": {
                        "spot": "wss://sstream.asterdex.com/ws",
                        "swap": "wss://fstream.asterdex.com/ws",
                    },
                },
            }
        }
        self.markets = {SYMBOL: dict(ASTER_MARKET)}
        self.markets_by_id = {MARKET_ID: dict(ASTER_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.signed_calls: list[tuple[str, Any]] = []
        self.open_orders: dict[str, dict[str, Any]] = {}
        self.history: list[dict[str, Any]] = []
        self.positions: list[Mapping[str, Any]] = []
        self.trades: list[Mapping[str, Any]] = []
        self._sequence = 0

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", None))

    async def close(self) -> None:
        self.calls.append(("close", None))

    def sign(self, path: Any, api: Any = None, method: str = "GET", params: Any = None) -> Any:
        self.signed_calls.append((path, dict(params or {})))
        return {"url": path, "method": method}

    def amount_to_precision(self, symbol: str, amount: Any) -> str:
        return str(amount)

    def price_to_precision(self, symbol: str, price: Any) -> str:
        return str(price)

    def market(self, symbol: str) -> dict[str, Any]:
        return self.markets[symbol]

    async def fetch_balance(self) -> Any:
        self.calls.append(("fetch_balance", None))
        return {
            "free": {},
            "used": {},
            "total": {},
            "info": [
                {
                    "accountAlias": "fWuXmYfWFz",
                    "asset": "USDT",
                    "balance": "1000.00000000",
                    "crossWalletBalance": "1000.00000000",
                    "availableBalance": "600.00000000",
                    "maxWithdrawAmount": "1000.00000000",
                }
            ],
        }

    async def fetch_positions(self, symbols: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_positions", params))
        return [dict(position) for position in self.positions]

    async def fetch_ticker(self, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_ticker", symbol))
        return {
            "symbol": symbol,
            "last": 30000.0,
            "bid": 29999.9,
            "ask": 30000.1,
            "mark": None,
            "index": None,
            "markPrice": None,
            "indexPrice": None,
            "timestamp": int(datetime.now(UTC).timestamp() * 1000),
            "info": {},
        }

    async def fapiPublicGetV3PremiumIndex(self, params: Any = None) -> Any:
        self.calls.append(("premium_index", params))
        return [
            {"symbol": MARKET_ID, "markPrice": "30010.5", "indexPrice": "30005.0"},
        ]

    async def create_order(
        self, symbol: Any, order_type: Any, side: Any, amount: Any, price: Any, params: Any
    ) -> Any:
        params = dict(params or {})
        self.calls.append(("create_order", (symbol, order_type, side, amount, price, params)))
        self._sequence += 1
        order_id = str(2_500_000_000 + self._sequence)
        client_order_id = params.get("clientOrderId")
        orig_type = _orig_type(str(order_type), params)
        stop_price = float(
            params.get("stopLossPrice")
            or params.get("takeProfitPrice")
            or params.get("triggerPrice")
            or params.get("stopPrice")
            or 0.0
        )
        status = "open"
        entry = _unified_order(
            order_id,
            client_order_id=client_order_id if isinstance(client_order_id, str) else None,
            order_type=str(order_type),
            orig_type=orig_type,
            side=str(side),
            amount=float(amount),
            price=None if price is None else float(price),
            status=status,
            stop_price=stop_price,
            reduce_only=bool(params.get("reduceOnly")),
            working_type=str(params.get("workingType") or "CONTRACT_PRICE"),
        )
        entry["info"]["status"] = "NEW"
        self.open_orders[order_id] = entry
        return dict(entry)

    def _match(self, order_id: Any, params: Mapping[str, Any]) -> dict[str, Any] | None:
        client_order_id = params.get("clientOrderId") or params.get("origClientOrderId")
        for entry in (*self.open_orders.values(), *self.history):
            if client_order_id is not None and entry.get("clientOrderId") == client_order_id:
                return entry
            if order_id is not None and entry.get("id") == str(order_id):
                return entry
        return None

    async def fetch_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_order", (order_id, symbol, params)))
        entry = self._match(order_id, params or {})
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        return dict(entry)

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_open_orders", (symbol, since, limit, params)))
        return [
            dict(entry)
            for entry in self.open_orders.values()
            if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_orders", (symbol, since, limit, params)))
        return [
            dict(entry) for entry in self.history if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", (symbol, since, limit, params)))
        return [
            dict(trade)
            for trade in self.trades
            if (symbol is None or trade.get("symbol") == symbol)
            and (since is None or int(trade.get("timestamp") or 0) >= since)
        ][: limit or len(self.trades)]

    async def cancel_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        params = params or {}
        self.calls.append(("cancel_order", (order_id, symbol, params)))
        entry = self._match(order_id, params)
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        stored = self.open_orders.get(str(entry.get("id")))
        if stored is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        stored["status"] = "canceled"
        stored["info"]["status"] = "CANCELED"
        self.history.append(dict(stored))
        del self.open_orders[str(entry.get("id"))]
        return dict(stored)


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeAsterExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeAsterExchange:
        instance = FakeAsterExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: Any) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=ASTER_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )


async def connected(
    factory: RecordingFactory, *capabilities: Any
) -> tuple[CcxtAdapter, FakeAsterExchange]:
    config = CcxtConfig(
        "aster",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.SANDBOX,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry(*capabilities))
    await adapter.connect()
    return adapter, factory.instances[0]


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "aster", recording)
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
        expire_at=(
            datetime.now(UTC) + timedelta(hours=1) if time_in_force is TimeInForce.GTD else None
        ),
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
    entry: dict[str, Any] = {
        "id": None,
        "symbol": SYMBOL,
        "timestamp": int(NOW.timestamp() * 1000),
        "datetime": "2026-12-29T12:00:00.000Z",
        "lastUpdateTimestamp": int(NOW.timestamp() * 1000),
        "contracts": 0.0031,
        "side": "long",
        "entryPrice": 30000.0,
        "notional": 93.0,
        "liquidationPrice": None,
        "leverage": 10.0,
        "marginMode": "cross",
        "initialMargin": None,
        "maintenanceMargin": None,
        "unrealizedPnl": 0.0,
        "realizedPnl": 0.0,
        "percentage": None,
        "contractSize": 1.0,
        "info": {"symbol": MARKET_ID, "positionAmt": "0.0031", "positionSide": "BOTH"},
    }
    entry.update(overrides)
    return entry


def is_protection(entry: Mapping[str, Any]) -> bool:
    candidate = entry.get("clientOrderId")
    info = entry.get("info")
    if not isinstance(candidate, str) and isinstance(info, Mapping):
        candidate = info.get("clientOrderId")
    return aster_is_protection_id(candidate)


def open_protection(exchange: FakeAsterExchange) -> list[dict[str, Any]]:
    """Return every resting protective order in the single order space."""
    return [
        entry
        for entry in exchange.open_orders.values()
        if entry.get("status") == "open" and is_protection(entry)
    ]


# ---------------------------------------------------------------------------
# Connection and environment
# ---------------------------------------------------------------------------


async def test_sandbox_environment_rewrites_the_endpoint_set(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    api = exchange.urls["api"]
    assert api["fapiPublic"] == "https://fapi.asterdex-testnet.com/fapi"
    assert api["fapiPrivate"] == "https://fapi.asterdex-testnet.com/fapi"
    assert api["sapiPublic"] == "https://sapi.asterdex-testnet.com/api"
    assert api["sapiPrivate"] == "https://sapi.asterdex-testnet.com/api"
    assert api["ws"]["private"]["swap"] == "wss://fstream.asterdex-testnet.com/ws"
    assert api["ws"]["public"]["swap"] == "wss://fstream.asterdex-testnet.com/stream"


async def test_demo_environment_is_refused(factory: RecordingFactory) -> None:
    demo_key = ExchangeProfileKey("aster", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)
    demo_registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=demo_key,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(),
            ),
        )
    )
    config = CcxtConfig(
        "aster",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.DEMO,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=demo_registry)
    with pytest.raises(Exception, match="testnet"):
        await adapter.connect()


async def test_client_parameters_map_the_agent_key_pair() -> None:
    parameters: dict[str, Any] = {"apiKey": "0xagent", "secret": "0xmaster", "options": {}}
    adapter = CcxtAdapter(
        CcxtConfig(
            "aster",
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
            environment=CcxtEnvironment.SANDBOX,
            account_mode="net",
        ),
        profile_registry=registry(),
    )
    adapter._behavior.client_parameters(parameters)

    assert parameters["privateKey"] == "0xagent"
    assert "apiKey" not in parameters
    assert "secret" not in parameters
    options = parameters["options"]
    assert options["asterUserAddress"] == "0xmaster"
    assert options["builderFee"] is False
    assert options["defaultType"] == "swap"
    assert options["v3ChainId"] == 714
    assert options["fetchOpenOrders"]["warnIfNoSymbol"] is False


def test_default_type_is_set_without_credentials() -> None:
    parameters: dict[str, Any] = {"options": {}}
    adapter = CcxtAdapter(
        CcxtConfig(
            "aster",
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
            environment=CcxtEnvironment.SANDBOX,
            account_mode="net",
        ),
        profile_registry=registry(),
    )
    adapter._behavior.client_parameters(parameters)

    assert parameters["options"]["defaultType"] == "swap"
    assert "privateKey" not in parameters


async def test_sign_injects_the_master_user_into_private_calls(
    factory: RecordingFactory,
) -> None:
    config = CcxtConfig(
        "aster",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.SANDBOX,
        account_mode="net",
        api_key="0xagent",
        api_secret="0xmaster",
    )
    adapter = CcxtAdapter(config, profile_registry=registry())
    await adapter.connect()
    exchange = factory.instances[0]

    exchange.sign("v3/order", ["fapiPrivate", "v3", "order"], "GET", {})
    exchange.sign("v3/ticker/24hr", ["fapiPublic", "v3", "ticker", "24hr"], "GET", {})

    private_params = exchange.signed_calls[0][1]
    public_params = exchange.signed_calls[1][1]
    assert private_params["user"] == "0xmaster"
    assert "user" not in public_params


# ---------------------------------------------------------------------------
# Market data
# ---------------------------------------------------------------------------


async def test_prepare_markets_swaps_in_the_trading_candidate(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    client = adapter._client
    assert client is exchange

    delisted = dict(ASTER_MARKET)
    delisted["info"] = {"symbol": "ETHUSDT", "status": "PRE_SETTLE", "baseAsset": "ETH"}
    delisted["id"] = "ETHUSDT"
    delisted["base"] = "ETH"
    live = dict(ASTER_MARKET)
    live["info"] = {"symbol": "ETHUSDT", "status": "TRADING", "baseAsset": "ETH"}
    live["id"] = "ETHUSDT"
    live["base"] = "ETH"
    eth_symbol = "ETH/USDT:USDT"
    delisted["symbol"] = eth_symbol
    live["symbol"] = eth_symbol
    exchange.markets[eth_symbol] = delisted
    exchange.markets_by_id["ETHUSDT"] = [delisted, live]
    exchange.symbols = [*exchange.markets.keys()]

    adapter._behavior.prepare_markets(exchange)

    assert exchange.markets[eth_symbol] is live
    assert eth_symbol in exchange.markets


async def test_prepare_markets_drops_a_delisted_market_without_a_candidate(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    ghost = dict(ASTER_MARKET)
    ghost["info"] = {"symbol": "GHOSTUSDT", "status": "PRE_SETTLE"}
    ghost["id"] = "GHOSTUSDT"
    ghost_symbol = "GHOST/USDT:USDT"
    exchange.markets[ghost_symbol] = ghost
    exchange.markets_by_id["GHOSTUSDT"] = [ghost]
    exchange.symbols = [*exchange.markets.keys()]

    adapter._behavior.prepare_markets(exchange)

    assert ghost_symbol not in exchange.markets


async def test_fetch_ticker_backfills_mark_and_index(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    ticker = await exchange.fetch_ticker(SYMBOL)

    assert ticker["markPrice"] == "30010.5"
    assert ticker["indexPrice"] == "30005.0"


# ---------------------------------------------------------------------------
# Order requests
# ---------------------------------------------------------------------------


async def test_limit_order_request(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    result = await adapter.place_order(make_order())

    create = next(call for call in exchange.calls if call[0] == "create_order")
    _, arguments = create
    symbol, order_type, side, _amount, price, params = arguments
    assert symbol == SYMBOL
    assert order_type == "limit"
    assert side == "buy"
    assert price == "30000.1"
    assert params["clientOrderId"] == CLIENT_ORDER_ID
    assert params["timeInForce"] == "GTC"
    assert "triggerPrice" not in params
    assert result.client_order_id == CLIENT_ORDER_ID


async def test_market_order_request(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET))

    _, arguments = next(call for call in exchange.calls if call[0] == "create_order")
    _symbol, order_type, _side, _amount, price, params = arguments
    assert order_type == "market"
    assert price is None
    assert params["clientOrderId"] == CLIENT_ORDER_ID


async def test_stop_order_request_carries_the_trigger_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP))

    _, arguments = next(call for call in exchange.calls if call[0] == "create_order")
    _symbol, order_type, _side, _amount, _price, params = arguments
    assert order_type == "market"
    assert params["triggerPrice"] == "31000"


async def test_stop_limit_order_request(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = next(call for call in exchange.calls if call[0] == "create_order")
    _symbol, order_type, _side, _amount, _price, params = arguments
    assert order_type == "limit"
    assert params["triggerPrice"] == "31000"


async def test_order_level_attachments_are_refused(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    order = make_order()
    order = UnifiedOrder(
        instrument=order.instrument,
        order_type=order.order_type,
        side=order.side,
        quantity=order.quantity,
        time_in_force=order.time_in_force,
        client_order_id=order.client_order_id,
        price=order.price,
        stop_price=order.stop_price,
        expire_at=order.expire_at,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
    )

    with pytest.raises(UnsupportedOrderTypeError):
        await adapter.place_order(order)


# ---------------------------------------------------------------------------
# Order lifecycle
# ---------------------------------------------------------------------------


async def test_cancel_order_by_client_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order())

    result = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert result.status is OrderStatus.CANCELLED
    cancel = next(call for call in reversed(exchange.calls) if call[0] == "cancel_order")
    _, arguments = cancel
    _order_id, symbol, params = arguments
    assert symbol == SYMBOL
    assert params["clientOrderId"] == CLIENT_ORDER_ID


async def test_get_order_by_client_id_reads_terminal_orders(
    factory: RecordingFactory,
) -> None:
    adapter, _exchange = await connected(factory)
    await adapter.place_order(make_order())
    await adapter.cancel_order(CLIENT_ORDER_ID)

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.status is OrderStatus.CANCELLED


async def test_recover_order_resolves_a_resting_order(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    await adapter.place_order(make_order())

    resolution = await adapter.recover_order(
        recovery_context(submitted_at=datetime.now(UTC) - timedelta(minutes=1))
    )

    assert resolution.kind is OrderResolutionKind.FOUND
    assert resolution.result is not None
    assert resolution.result.client_order_id == CLIENT_ORDER_ID


async def test_recover_order_reports_absent(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    resolution = await adapter.recover_order(
        recovery_context(submitted_at=datetime.now(UTC) - timedelta(minutes=1))
    )

    assert resolution.kind is OrderResolutionKind.ABSENT


async def test_fetch_open_orders_skips_protection_legs(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    assert await adapter.fetch_open_orders() == {}
    assert len(open_protection(exchange)) == 1


# ---------------------------------------------------------------------------
# Account state
# ---------------------------------------------------------------------------


async def test_fetch_positions_synthesizes_the_leg_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    positions = await adapter.fetch_positions()

    assert len(positions) == 1
    assert positions[0].position_id == POSITION_ID
    assert positions[0].quantity > 0


async def test_normalize_balance_response_rebuilds_free_used_total(
    factory: RecordingFactory,
) -> None:
    adapter, _exchange = await connected(factory)
    client = adapter._require_client()

    response = await client.fetch_balance()
    normalized = adapter._behavior.normalize_balance_response(response)

    assert normalized["free"] == {"USDT": "600.00000000"}
    assert normalized["used"] == {"USDT": "400.00000000"}
    assert normalized["total"] == {"USDT": "1000.00000000"}


async def test_fetch_fills_joins_trades_to_orders(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order())
    order_id = next(iter(exchange.open_orders))
    exchange.trades = [
        {
            "id": "189713889",
            "order": order_id,
            "clientOrderId": CLIENT_ORDER_ID,
            "symbol": SYMBOL,
            "side": "buy",
            "price": 30000.0,
            "amount": 0.5,
            "timestamp": int(NOW.timestamp() * 1000),
            "fee": {"cost": 0.01, "currency": "USDT"},
            "info": {},
        }
    ]

    fills = await adapter.fetch_fills(since=datetime.now(UTC) - timedelta(hours=1))

    assert CLIENT_ORDER_ID in fills
    assert len(fills[CLIENT_ORDER_ID]) == 1


# ---------------------------------------------------------------------------
# Position protection
# ---------------------------------------------------------------------------


async def test_modify_position_tpsl_places_owned_trigger_legs(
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

    legs = open_protection(exchange)
    assert len(legs) == 2
    params_seen = {
        call[1][-1].get("stopLossPrice") or call[1][-1].get("takeProfitPrice")
        for call in exchange.calls
        if call[0] == "create_order"
        and aster_is_protection_id((call[1][-1] or {}).get("clientOrderId"))
    }
    assert params_seen == {"28000", "35000"}
    for entry in legs:
        info = entry["info"]
        assert info["origType"] in {"STOP_MARKET", "TAKE_PROFIT_MARKET"}
        assert info["reduceOnly"] is True
        assert info["stopPrice"] != "0.00"

    read = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("35000")
    assert read[1] is not None and read[1].trigger_price == Decimal("28000")


async def test_modify_position_tpsl_reprices_with_fresh_ids(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    first = open_protection(exchange)
    assert len(first) == 1

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("27000")),
    )
    second = open_protection(exchange)
    assert len(second) == 1
    assert second[0]["clientOrderId"] != first[0]["clientOrderId"]


async def test_clear_position_tpsl_removes_only_the_named_side(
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
    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, stop_loss=True)

    read = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None
    assert read[1] is None
    assert len(open_protection(exchange)) == 1


async def test_clear_position_tpsl_on_a_flat_position_cancels_owned_legs(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    exchange.positions = [make_position(contracts=0.0, side=None)]

    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, stop_loss=True)

    assert open_protection(exchange) == []
    assert await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID) is None


async def test_modify_position_tpsl_rejects_a_wrong_side_price(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    with pytest.raises(InvalidOrderError):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            POSITION_ID,
            stop_loss=TpSlAttachment(trigger_price=Decimal("31000")),
        )
    assert open_protection(exchange) == []


def test_protection_client_order_id_is_deterministic() -> None:
    tp_id, sl_id = aster_protection_client_order_ids(
        POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
    )
    assert tp_id is not None and sl_id is not None
    assert tp_id != sl_id
    assert aster_is_protection_id(tp_id)
    assert aster_is_protection_id(sl_id)

    again_tp, again_sl = aster_protection_client_order_ids(
        POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
    )
    assert (again_tp, again_sl) == (tp_id, sl_id)

    repriced_tp, _ = aster_protection_client_order_ids(
        POSITION_ID,
        take_profit_price="36000",
        stop_loss_price="28000",
    )
    assert repriced_tp != tp_id


def test_parse_protection_entry_reads_trigger_and_basis() -> None:
    tp_id, sl_id = aster_protection_client_order_ids(
        POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        take_profit_type="MARK_PRICE",
    )
    tp_entry = _unified_order(
        "1",
        client_order_id=tp_id,
        order_type="market",
        orig_type="TAKE_PROFIT_MARKET",
        side="sell",
        amount=0.0031,
        price=None,
        status="open",
        stop_price=35000.0,
        reduce_only=True,
        working_type="MARK_PRICE",
    )
    sl_entry = _unified_order(
        "2",
        client_order_id=sl_id,
        order_type="market",
        orig_type="STOP_MARKET",
        side="sell",
        amount=0.0031,
        price=None,
        status="open",
        stop_price=28000.0,
        reduce_only=True,
    )

    parsed_tp = parse_aster_protection_entry(tp_entry)
    assert parsed_tp.take_profit is not None
    assert parsed_tp.take_profit.trigger_price == Decimal("35000.0")
    assert parsed_tp.stop_loss is None

    parsed_sl = parse_aster_protection_entry(sl_entry)
    assert parsed_sl.stop_loss is not None
    assert parsed_sl.stop_loss.trigger_price == Decimal("28000.0")
    assert parsed_sl.take_profit is None


def test_parse_protection_entry_rejects_a_type_mask_disagreement() -> None:
    tp_id, _ = aster_protection_client_order_ids(
        POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
    )
    entry = _unified_order(
        "1",
        client_order_id=tp_id,
        order_type="market",
        orig_type="STOP_MARKET",
        side="sell",
        amount=0.0031,
        price=None,
        status="open",
        stop_price=28000.0,
        reduce_only=True,
    )

    with pytest.raises(Exception, match="disagrees"):
        parse_aster_protection_entry(entry)


# ---------------------------------------------------------------------------
# Stream translation
# ---------------------------------------------------------------------------


async def test_stream_trigger_order_type_is_normalized(factory: RecordingFactory) -> None:
    """ccxt.pro emits the raw lowercase venue type; it must parse as a trigger."""
    adapter, _ = await connected(factory)
    entry = _unified_order(
        "2541082966",
        client_order_id=CLIENT_ORDER_ID,
        order_type="stop",
        orig_type="STOP",
        side="buy",
        amount=0.002,
        price=49863.4,
        status="open",
        stop_price=49813.6,
    )
    record = adapter._behavior.translate_stream_order(
        entry, instrument=BTC_USDT_SWAP, fallback_time=NOW
    )
    assert record is not None
    assert record.order_type is OrderType.STOP_LIMIT
    assert record.client_order_id == CLIENT_ORDER_ID


async def test_stream_stop_market_order_type_is_normalized(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    entry = _unified_order(
        "2541082967",
        client_order_id=CLIENT_ORDER_ID,
        order_type="stop_market",
        orig_type="STOP_MARKET",
        side="sell",
        amount=0.002,
        price=None,
        status="open",
        stop_price=46800.0,
        reduce_only=True,
    )
    record = adapter._behavior.translate_stream_order(
        entry, instrument=BTC_USDT_SWAP, fallback_time=NOW
    )
    assert record is not None
    assert record.order_type is OrderType.STOP


async def test_stream_position_flat_both_row_without_memory_is_dropped(
    factory: RecordingFactory,
) -> None:
    """A flat ACCOUNT_UPDATE row keeps no id until a side was seen."""
    adapter, _ = await connected(factory)
    entry = make_position(contracts=0.0, side="both", entryPrice=0.0)
    entry["info"] = {"symbol": MARKET_ID, "pa": "0", "ps": "BOTH"}
    position = adapter._behavior.translate_stream_position(
        entry, instrument=BTC_USDT_SWAP, fallback_time=NOW
    )
    assert position.quantity == 0
    assert position.position_id is None


async def test_stream_position_remembers_side_for_flat_rows(
    factory: RecordingFactory,
) -> None:
    """A flat row after a live leg closes it under the remembered id."""
    adapter, _ = await connected(factory)
    behavior = adapter._behavior
    opened = behavior.translate_stream_position(
        make_position(), instrument=BTC_USDT_SWAP, fallback_time=NOW
    )
    assert opened.position_id == POSITION_ID

    flat = make_position(contracts=0.0, side="both", entryPrice=0.0)
    flat["info"] = {"symbol": MARKET_ID, "pa": "0", "ps": "BOTH"}
    closed = behavior.translate_stream_position(flat, instrument=BTC_USDT_SWAP, fallback_time=NOW)
    assert closed.quantity == 0
    assert closed.position_id == POSITION_ID
