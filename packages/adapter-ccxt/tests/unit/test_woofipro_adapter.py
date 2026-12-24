"""WOOFi Pro linear swap adapter wiring against a scripted Orderly testnet.

The fake reproduces the shape the adapter depends on: two order spaces
(regular ``order_id`` rows and algo ``algo_order_id`` rows reached through
``fetch2`` on ``algo/orders``, ``algo/order``, ``algo/client/order/{cid}``,
and ``algo/order/{id}``), ``client_order_id`` echoing as 32 lowercase hex
characters, algo rows invisible to the regular order listings, position rows
with a signed ``position_qty`` and a stable position-event ``timestamp`` but
no venue id, and POSITIONAL_TP_SL structures whose TP/SL legs live under
``child_orders``.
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
    from_woofipro_client_order_id,
    to_venue_client_order_id,
    to_woofipro_client_order_id,
)
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.errors import InvalidOrderError, OrderNotFoundError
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
VENUE_CLIENT_ID = to_woofipro_client_order_id(CLIENT_ORDER_ID)
NOW = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
OPENED_MS = 1_796_500_000_000
INSTRUMENT_ID = "PERP_BTC_USDC"
SYMBOL = "BTC/USDC:USDC"
POSITION_ID = f"{INSTRUMENT_ID}:{OPENED_MS}"

BTC_USDC_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDC",
    asset_class=AssetClass.FUTURES,
    currency="USDC",
    multiplier=Decimal("1"),
    platform_symbol=SYMBOL,
)

WOOFI_KEY = ExchangeProfileKey("woofipro", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)

WOOFI_MARKET: dict[str, Any] = {
    "id": INSTRUMENT_ID,
    "symbol": SYMBOL,
    "base": "BTC",
    "quote": "USDC",
    "settle": "USDC",
    "settleId": "USDC",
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
}

_ALGO_ACTIVE = frozenset({"NEW", "TRIGGERED", "CANCEL_SENT"})


def public(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in entry.items() if not key.startswith("_")}


def _venue_status(algo_status: object) -> str:
    return {
        "NEW": "open",
        "TRIGGERED": "open",
        "CANCEL_SENT": "open",
        "FILLED": "closed",
        "CANCELLED": "canceled",
    }.get(str(algo_status or "").upper(), "open")


def _unified_from_algo(row: Mapping[str, Any]) -> dict[str, Any]:
    order_type = str(row.get("type") or "MARKET").lower()
    trigger = row.get("trigger_price")
    return {
        "id": str(row.get("algo_order_id")),
        "clientOrderId": row.get("client_order_id") or None,
        "symbol": SYMBOL,
        "type": "limit" if order_type == "limit" else "market",
        "side": str(row.get("side") or "").lower(),
        "price": row.get("price") if order_type == "limit" else None,
        "amount": row.get("quantity"),
        "filled": row.get("total_executed_quantity", "0"),
        "remaining": None,
        "average": row.get("average_executed_price"),
        "triggerPrice": float(trigger) if trigger not in (None, "") else None,
        "status": _venue_status(row.get("algo_status")),
        "timestamp": row.get("created_time"),
        "lastTradeTimestamp": None,
        "lastUpdateTimestamp": row.get("updated_time"),
        "timeInForce": "GTC",
        "postOnly": False,
        "reduceOnly": bool(row.get("reduce_only")),
        "info": dict(row),
    }


def _unified_from_regular(row: Mapping[str, Any]) -> dict[str, Any]:
    order_type = str(row.get("type") or "LIMIT").lower()
    status = str(row.get("status") or "NEW").upper()
    unified_status = {
        "NEW": "open",
        "PARTIALLY_FILLED": "open",
        "FILLED": "closed",
        "CANCELLED": "canceled",
    }.get(status, "open")
    return {
        "id": str(row.get("order_id")),
        "clientOrderId": row.get("client_order_id") or None,
        "symbol": SYMBOL,
        "type": "limit" if order_type == "limit" else "market",
        "side": str(row.get("side") or "").lower(),
        "price": row.get("price") if order_type == "limit" else None,
        "amount": row.get("quantity"),
        "filled": row.get("total_executed_quantity", "0"),
        "remaining": None,
        "average": row.get("average_price"),
        "status": unified_status,
        "timestamp": row.get("created_time"),
        "lastTradeTimestamp": None,
        "lastUpdateTimestamp": row.get("updated_time"),
        "timeInForce": "GTC",
        "postOnly": False,
        "reduceOnly": bool(row.get("reduce_only")),
        "info": dict(row),
    }


def _algo_row(
    order_type: str,
    side: str,
    amount: Any,
    price: Any,
    params: Mapping[str, Any],
    *,
    sequence: int,
) -> dict[str, Any]:
    """Build one raw Orderly algo row the way the venue stores it."""
    now = int(datetime.now(UTC).timestamp() * 1000)
    algo_type = str(params.get("algoType") or params.get("algo_type") or "STOP")
    if algo_type == "STOP":
        # The venue reclassifies a stored STOP by direction: a buy trigger
        # below the market becomes a take profit, a reduce-only sell becomes
        # a stop loss.
        if side == "buy":
            algo_type = "TAKE_PROFIT"
        elif params.get("reduceOnly"):
            algo_type = "STOP_LOSS"
    return {
        "algo_order_id": 4_053_000_000 + sequence,
        "symbol": INSTRUMENT_ID,
        "algo_type": algo_type,
        "algo_status": "NEW",
        "side": side.upper(),
        "type": "LIMIT" if order_type == "limit" else "MARKET",
        "quantity": str(amount),
        "price": str(price) if order_type == "limit" and price is not None else "0",
        "trigger_price": str(params.get("triggerPrice")),
        "trigger_price_type": "MARK_PRICE",
        "reduce_only": bool(params.get("reduceOnly")),
        "client_order_id": params.get("clientOrderId") or "",
        "parent_algo_order_id": 0,
        "child_orders": [],
        "total_executed_quantity": "0",
        "average_executed_price": "0",
        "created_time": now,
        "updated_time": now,
    }


def _regular_row(
    order_type: str,
    side: str,
    amount: Any,
    price: Any,
    params: Mapping[str, Any],
    *,
    sequence: int,
) -> dict[str, Any]:
    now = int(datetime.now(UTC).timestamp() * 1000)
    return {
        "order_id": 4_052_000_000 + sequence,
        "symbol": INSTRUMENT_ID,
        "client_order_id": params.get("clientOrderId") or "",
        "side": side.upper(),
        "type": order_type.upper(),
        "quantity": str(amount),
        "price": str(price) if order_type == "limit" and price is not None else "0",
        "status": "NEW",
        "reduce_only": bool(params.get("reduceOnly")),
        "total_executed_quantity": "0",
        "average_price": "0",
        "created_time": now,
        "updated_time": now,
    }


def _tpsl_row(payload: Mapping[str, Any], *, sequence: int) -> dict[str, Any]:
    """Build the POSITIONAL_TP_SL row ``POST /v1/algo/order`` creates."""
    now = int(datetime.now(UTC).timestamp() * 1000)
    children = []
    for child in payload.get("child_orders") or []:
        if not isinstance(child, Mapping):
            continue
        children.append(
            {
                "algo_order_id": 4_054_000_000 + sequence * 10 + len(children),
                "symbol": child.get("symbol"),
                "algo_type": child.get("algo_type"),
                "algo_status": "NEW",
                "side": child.get("side"),
                "type": child.get("type"),
                "trigger_price": child.get("trigger_price"),
                "trigger_price_type": child.get("trigger_price_type"),
                "reduce_only": True,
                "client_order_id": "",
                "parent_algo_order_id": 4_053_500_000 + sequence,
                "child_orders": [],
                "total_executed_quantity": "0",
                "average_executed_price": "0",
                "created_time": now,
                "updated_time": now,
            }
        )
    return {
        "algo_order_id": 4_053_500_000 + sequence,
        "symbol": payload.get("symbol"),
        "algo_type": payload.get("algo_type"),
        "algo_status": "NEW",
        "side": "",
        "type": "",
        "quantity": "0",
        "price": "0",
        "trigger_price": "0",
        "trigger_price_type": payload.get("trigger_price_type"),
        "reduce_only": False,
        "client_order_id": "",
        "parent_algo_order_id": 0,
        "child_orders": children,
        "total_executed_quantity": "0",
        "average_executed_price": "0",
        "created_time": now,
        "updated_time": now,
    }


class FakeWoofiExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.markets = {SYMBOL: dict(WOOFI_MARKET)}
        self.sandbox: list[bool] = []
        self.calls: list[tuple[str, Any]] = []
        self._sequence = 0
        self.positions: list[dict[str, Any]] = []
        self.orders: dict[str, dict[str, Any]] = {}
        self.orders_done: list[dict[str, Any]] = []
        self.algo: dict[str, dict[str, Any]] = {}
        self.trades: list[dict[str, Any]] = []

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

    async def fetch_balance(self) -> Any:
        return {
            "free": {"USDC": 1000.0},
            "used": {"USDC": 0.0},
            "total": {"USDC": 1000.0},
            "info": {"success": True, "data": {}},
        }

    async def fetch_positions(self, symbols: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_positions", (symbols, params)))
        return [dict(position) for position in self.positions]

    async def fetch_ticker(self, symbol: Any = None) -> Any:
        self.calls.append(("fetch_ticker", symbol))
        return {
            "symbol": symbol,
            "last": 30000.0,
            "bid": 29999.9,
            "ask": 30000.1,
            "markPrice": 30000.0,
            "timestamp": int(datetime.now(UTC).timestamp() * 1000),
            "info": {},
        }

    async def create_order(
        self, symbol: Any, order_type: Any, side: Any, amount: Any, price: Any, params: Any
    ) -> Any:
        params = params or {}
        self.calls.append(("create_order", (symbol, order_type, side, amount, price, params)))
        self._sequence += 1
        is_algo = any(
            key in params
            for key in ("triggerPrice", "stopLoss", "takeProfit", "childOrders", "algoType")
        )
        if is_algo:
            row = _algo_row(
                str(order_type), str(side), amount, price, params, sequence=self._sequence
            )
            self.algo[str(row["algo_order_id"])] = row
            return _unified_from_algo(row)
        row = _regular_row(
            str(order_type), str(side), amount, price, params, sequence=self._sequence
        )
        self.orders[str(row["order_id"])] = row
        return _unified_from_regular(row)

    async def fetch_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_order", (order_id, symbol)))
        row = self.orders.get(str(order_id))
        if row is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        return _unified_from_regular(row)

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_open_orders", (symbol, since, limit, params)))
        return [_unified_from_regular(row) for row in self.orders.values()]

    async def fetch_closed_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_closed_orders", (symbol, since, limit, params)))
        return [_unified_from_regular(row) for row in self.orders_done]

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", (symbol, since, limit)))
        return [dict(trade) for trade in self.trades]

    async def cancel_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        params = params or {}
        self.calls.append(("cancel_order", (order_id, symbol, params)))
        wanted = params.get("clientOrderId") or order_id
        row = self.orders.pop(str(order_id), None)
        if row is None:
            for key, candidate in self.orders.items():
                if candidate.get("client_order_id") == wanted:
                    row = self.orders.pop(key)
                    break
        if row is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        row["status"] = "CANCELLED"
        self.orders_done.append(row)
        return _unified_from_regular(row)

    async def fetch2(
        self,
        path: Any,
        api: Any = None,
        method: Any = "GET",
        params: Any = None,
        **kwargs: Any,
    ) -> Any:
        method = str(method or "GET").upper()
        params = params or {}
        self.calls.append(("fetch2", (path, api, method, params)))
        if path == "algo/orders" and method == "GET":
            wanted = params.get("symbol")
            rows = [
                dict(row)
                for row in self.algo.values()
                if wanted in (None, "") or row.get("symbol") == wanted
            ]
            return {"success": True, "data": {"rows": rows}}
        if path == "algo/order" and method == "POST":
            self._sequence += 1
            row = _tpsl_row(params, sequence=self._sequence)
            self.algo[str(row["algo_order_id"])] = row
            return {"success": True, "data": {"algo_order_id": row["algo_order_id"]}}
        if path == "algo/order" and method == "DELETE":
            row = self.algo.get(str(params.get("order_id")))
            if row is None:
                raise ccxt_errors.OrderNotFound(str(params.get("order_id")))
            row["algo_status"] = "CANCELLED"
            row["updated_time"] = int(datetime.now(UTC).timestamp() * 1000)
            return {"success": True, "data": {}}
        if isinstance(path, str) and path.startswith("algo/client/order/") and method == "GET":
            client_id = path.rsplit("/", 1)[-1]
            for row in self.algo.values():
                if row.get("client_order_id") == client_id:
                    return {"success": True, "data": dict(row)}
            raise ccxt_errors.ExchangeError(
                '{"success":false,"code":-1006,"message":"order not exists"}'
            )
        if isinstance(path, str) and path.startswith("algo/order/") and method == "GET":
            algo_id = path.rsplit("/", 1)[-1]
            row = self.algo.get(algo_id)
            if row is None:
                raise ccxt_errors.ExchangeError(
                    '{"success":false,"code":-1006,"message":"order not exists"}'
                )
            return {"success": True, "data": dict(row)}
        raise ccxt_errors.NotSupported(f"fake fetch2 {method} {path}")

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
        self.instances: list[FakeWoofiExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeWoofiExchange:
        instance = FakeWoofiExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: Any) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=WOOFI_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )


async def connected(
    factory: RecordingFactory, *capabilities: Any
) -> tuple[CcxtAdapter, FakeWoofiExchange]:
    config = CcxtConfig(
        "woofipro",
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
    monkeypatch.setattr(ccxt_async, "woofipro", recording)
    return recording


def make_order(
    order_type: OrderType = OrderType.LIMIT,
    *,
    time_in_force: TimeInForce = TimeInForce.GTC,
    price: Decimal | None = Decimal("30000.1"),
    side: OrderSide = OrderSide.BUY,
    reduce_only: bool = False,
) -> UnifiedOrder:
    if order_type is OrderType.MARKET:
        price = None
    stop_price = None
    if order_type in (OrderType.STOP, OrderType.STOP_LIMIT):
        stop_price = Decimal("29000") if side is OrderSide.SELL else Decimal("31000")
    if order_type is OrderType.STOP_LIMIT:
        price = price or Decimal("30000.1")
    return UnifiedOrder(
        instrument=BTC_USDC_SWAP,
        order_type=order_type,
        side=side,
        quantity=Decimal("0.5"),
        time_in_force=time_in_force,
        client_order_id=CLIENT_ORDER_ID,
        price=price,
        stop_price=stop_price,
        reduce_only=reduce_only,
    )


def recovery_context(*, submitted_at: datetime) -> OrderRecoveryContext:
    intent = OrderSubmissionIntent(
        client_order_id=CLIENT_ORDER_ID,
        correlation_id="correlation",
        instrument=BTC_USDC_SWAP,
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
        "symbol": INSTRUMENT_ID,
        "timestamp": OPENED_MS,
        "position_qty": "0.001",
        "pending_long_qty": "0",
        "pending_short_qty": "0",
        "average_open_price": "30000",
        "settle_price": "30000",
        "mark_price": "30000",
        "leverage": 10,
        "margin_mode": "CROSS",
        "imr": "0.1",
        "mmr": "0.006",
        "unsettled_pnl": "0",
        "seq": "1796500000000000002",
        "updated_time": OPENED_MS,
    }
    entry: dict[str, Any] = {
        "id": None,
        "symbol": SYMBOL,
        "timestamp": OPENED_MS,
        "datetime": "2026-12-10T12:00:00.000Z",
        "lastUpdateTimestamp": OPENED_MS,
        "contracts": 0.001,
        "side": "long",
        "entryPrice": 30000.0,
        "notional": 30.0,
        "liquidationPrice": None,
        "leverage": 10,
        "marginMode": "cross",
        "initialMargin": 3.0,
        "maintenanceMargin": 0.18,
        "unrealizedPnl": 0.0,
        "realizedPnl": 0.0,
        "percentage": None,
        "contractSize": 1.0,
        "info": info,
    }
    for key, value in overrides.items():
        if key in info:
            info[key] = value
        else:
            entry[key] = value
    return entry


def is_protection(row: Mapping[str, Any]) -> bool:
    return (
        row.get("algo_type") == "POSITIONAL_TP_SL"
        and str(row.get("algo_status") or "").upper() in _ALGO_ACTIVE
    )


# ---------------------------------------------------------------------------
# Connection and capabilities
# ---------------------------------------------------------------------------


async def test_sandbox_environment_uses_set_sandbox_mode(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    assert exchange.sandbox == [True]


async def test_declared_order_types(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    declared = adapter._behavior.declared_order_types()
    assert declared == frozenset(
        {OrderType.MARKET, OrderType.LIMIT, OrderType.STOP, OrderType.STOP_LIMIT}
    )
    assert adapter.supported_order_types() == declared


async def test_balance_stream_is_opted_out(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    assert adapter._behavior.supports_balance_stream() is False


async def test_client_id_codec_round_trip() -> None:
    venue_id = to_venue_client_order_id("woofipro", CLIENT_ORDER_ID)

    assert venue_id == VENUE_CLIENT_ID
    assert len(venue_id) == 32
    assert "-" not in venue_id
    assert from_woofipro_client_order_id(venue_id) == CLIENT_ORDER_ID


async def test_client_id_codec_rejects_free_text() -> None:
    with pytest.raises(InvalidOrderError):
        to_woofipro_client_order_id("not-a-uuid")


async def test_client_id_codec_leaves_protection_ids_verbatim() -> None:
    assert from_woofipro_client_order_id("uteabc123") == "uteabc123"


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
    assert result.status is OrderStatus.OPEN


async def test_market_order_omits_the_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET))

    _, arguments = exchange.calls[-1]
    assert arguments[1] == "market"
    assert arguments[4] is None


async def test_reduce_only_flag_reaches_the_request(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET, side=OrderSide.SELL, reduce_only=True))

    _, arguments = exchange.calls[-1]
    assert arguments[-1]["reduceOnly"] is True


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


async def test_algo_row_is_not_a_protection_structure(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP))

    row = next(iter(exchange.algo.values()))
    # The venue reclassifies a buy stop as TAKE_PROFIT; user trigger orders
    # must still surface in the open order listing.
    assert row["algo_type"] == "TAKE_PROFIT"
    open_orders = await adapter.fetch_open_orders()
    assert CLIENT_ORDER_ID in open_orders


# ---------------------------------------------------------------------------
# Lookup, cancel, recovery
# ---------------------------------------------------------------------------


async def test_client_id_round_trips_through_the_algo_lookup(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    placed = await adapter.place_order(make_order(OrderType.STOP))

    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert found is not None
    assert found.platform_order_id == placed.platform_order_id


async def test_cancel_trigger_uses_the_algo_delete_route(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.STOP))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    deletes = [
        arguments
        for name, arguments in exchange.calls
        if name == "fetch2" and arguments[0] == "algo/order" and arguments[2] == "DELETE"
    ]
    assert deletes == [
        (
            "algo/order",
            ["v1", "private"],
            "DELETE",
            {"order_id": int(placed.platform_order_id), "symbol": INSTRUMENT_ID},
        )
    ]
    row = exchange.algo[placed.platform_order_id]
    assert row["algo_status"] == "CANCELLED"


async def test_cancel_regular_order_uses_the_generic_route(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    assert any(
        name == "cancel_order"
        and isinstance(arguments, tuple)
        and len(arguments) == 3
        and arguments[2] == {"clientOrderId": VENUE_CLIENT_ID}
        for name, arguments in exchange.calls
    )


async def test_recover_order_finds_the_algo_order(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.STOP))

    resolution = await adapter.recover_order(recovery_context(submitted_at=NOW))

    assert resolution.kind is OrderResolutionKind.FOUND
    assert resolution.result is not None
    assert resolution.result.platform_order_id == placed.platform_order_id


async def test_recover_order_reports_absent_when_nothing_matches(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    resolution = await adapter.recover_order(recovery_context(submitted_at=NOW))

    assert resolution.kind is OrderResolutionKind.ABSENT


# ---------------------------------------------------------------------------
# Position identity
# ---------------------------------------------------------------------------


async def test_position_identity_is_synthesized_from_the_event_timestamp(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    positions = await adapter.fetch_positions()

    assert len(positions) == 1
    assert positions[0].position_id == POSITION_ID
    assert positions[0].opened_at == datetime.fromtimestamp(OPENED_MS / 1000, tz=UTC)


async def test_flat_position_rows_are_dropped(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position(contracts=0.0, side=None, timestamp=OPENED_MS + 1)]

    positions = await adapter.fetch_positions()

    assert positions == []


async def test_direction_flip_gets_a_new_position_id(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position(contracts=0.001, side="short", timestamp=OPENED_MS + 5000)]

    positions = await adapter.fetch_positions()

    assert len(positions) == 1
    assert positions[0].position_id == f"{INSTRUMENT_ID}:{OPENED_MS + 5000}"
    assert positions[0].quantity == Decimal("-0.001")


# ---------------------------------------------------------------------------
# Position protection — native POSITIONAL_TP_SL
# ---------------------------------------------------------------------------


async def test_protection_capability_requires_net_mode(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory, ProfileCapability.PROTECTION)
    exchange = factory.instances[0]
    exchange.positions = [make_position()]

    capability = adapter.position_protection_capability(BTC_USDC_SWAP)

    assert capability.supported is True
    assert capability.can_set_stop is True
    assert capability.can_set_take_profit is True
    assert capability.preserves_unmentioned_side is True


async def test_modify_get_clear_position_tpsl(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory, ProfileCapability.PROTECTION)
    exchange.positions = [make_position()]

    assert await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID) == (None, None)

    await adapter.modify_position_tpsl(
        BTC_USDC_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    read = await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is None
    assert read[1] is not None and read[1].trigger_price == Decimal("28000")

    await adapter.modify_position_tpsl(
        BTC_USDC_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
    )
    read = await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("35000")
    assert read[1] is not None and read[1].trigger_price == Decimal("28000")

    protective = [row for row in exchange.algo.values() if is_protection(row)]
    assert len(protective) == 1
    assert protective[0]["algo_type"] == "POSITIONAL_TP_SL"
    assert {child["algo_type"] for child in protective[0]["child_orders"]} == {
        "TAKE_PROFIT",
        "STOP_LOSS",
    }
    # Protection structures never leak into the open order listing.
    assert await adapter.fetch_open_orders() == {}

    await adapter.clear_position_tpsl(BTC_USDC_SWAP, POSITION_ID, stop_loss=True)
    read = await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("35000")
    assert read[1] is None

    await adapter.clear_position_tpsl(BTC_USDC_SWAP, POSITION_ID, take_profit=True)
    assert await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID) == (None, None)
    assert not any(is_protection(row) for row in exchange.algo.values())


async def test_clear_position_tpsl_on_a_flat_position_cancels_the_structure(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory, ProfileCapability.PROTECTION)
    exchange.positions = [make_position()]
    await adapter.modify_position_tpsl(
        BTC_USDC_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    exchange.positions = [make_position(contracts=0.0, side=None, timestamp=OPENED_MS + 1)]
    await adapter.clear_position_tpsl(BTC_USDC_SWAP, POSITION_ID, stop_loss=True)

    assert not any(is_protection(row) for row in exchange.algo.values())
    assert await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID) is None


async def test_modify_position_tpsl_without_a_position_cancels_and_raises(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory, ProfileCapability.PROTECTION)
    exchange.positions = [make_position()]
    await adapter.modify_position_tpsl(
        BTC_USDC_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    exchange.positions = []
    with pytest.raises(OrderNotFoundError):
        await adapter.modify_position_tpsl(
            BTC_USDC_SWAP,
            POSITION_ID,
            take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        )
    assert not any(is_protection(row) for row in exchange.algo.values())


# ---------------------------------------------------------------------------
# Stream translation
# ---------------------------------------------------------------------------


def _stream_algo_entry(**overrides: Any) -> dict[str, Any]:
    row = _algo_row(
        "market",
        "buy",
        "0.5",
        None,
        {"triggerPrice": "31000", "clientOrderId": VENUE_CLIENT_ID},
        sequence=99,
    )
    row.update(overrides)
    return {"info": dict(row), "symbol": SYMBOL}


async def test_stream_order_translates_an_algo_row(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    instrument = BTC_USDC_SWAP

    order = adapter._behavior.translate_stream_order(
        _stream_algo_entry(),
        instrument=instrument,
        fallback_time=NOW,
    )

    assert order is not None
    assert order.client_order_id == CLIENT_ORDER_ID
    assert order.platform_order_id is not None


async def test_stream_order_translates_a_camelcase_algo_row(
    factory: RecordingFactory,
) -> None:
    """Regression: algoexecutionreport rows carry camelCase raw fields."""
    adapter, _ = await connected(factory)
    entry = {
        "info": {
            "symbol": "PERP_BTC_USDC",
            "rootAlgoOrderId": 96400906,
            "parentAlgoOrderId": 0,
            "algoOrderId": 96400906,
            "clientOrderId": VENUE_CLIENT_ID,
            "algoType": "STOP_LOSS",
            "side": "BUY",
            "quantity": 0.001,
            "triggerStatus": "USELESS",
            "price": 45634.3,
            "type": "LIMIT_ORDER",
            "triggerTime": 0,
            "tradeId": 0,
            "matchId": "0",
            "feeAsset": "USDC",
            "totalExecutedQuantity": 0,
            "totalFee": 0,
            "timestamp": 1797590213594,
            "visibleQuantity": 0.001,
            "reduceOnly": False,
            "triggered": False,
            "rootAlgoStatus": "NEW",
            "algoStatus": "NEW",
            "triggerPrice": 45588.7,
            "triggerPriceType": "MARK_PRICE",
            "isActivated": False,
            "createdTime": 1797590213576,
            "marginMode": "CROSS",
        }
    }

    order = adapter._behavior.translate_stream_order(
        entry,
        instrument=BTC_USDC_SWAP,
        fallback_time=NOW,
    )

    assert order is not None
    assert order.client_order_id == CLIENT_ORDER_ID
    assert order.platform_order_id == "96400906"


async def test_stream_order_skips_protection_structures(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    entry = _stream_algo_entry(algo_type="POSITIONAL_TP_SL")
    order = adapter._behavior.translate_stream_order(
        entry,
        instrument=BTC_USDC_SWAP,
        fallback_time=NOW,
    )

    assert order is None


async def test_stream_order_skips_child_legs(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    entry = _stream_algo_entry(parent_algo_order_id=4_053_500_000)
    order = adapter._behavior.translate_stream_order(
        entry,
        instrument=BTC_USDC_SWAP,
        fallback_time=NOW,
    )

    assert order is None
