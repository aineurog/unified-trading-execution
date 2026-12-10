"""BingX linear swap adapter wiring against a scripted demo venue.

The fake reproduces the shape the adapter depends on: regular and trigger
orders share one listing selected only by symbol, the venue derives the order
type from ``stopPrice``/``price`` so the raw ``info.type`` is authoritative,
the client id echoes as ``clientOrderID``/``clientOrderId`` in 32 hex form,
position protection is owned reduce only trigger legs carrying deterministic
``ute<hash>`` ids bound through ``stopLossPrice``/``takeProfitPrice``, and
positions report a real ``positionId``.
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
    from_bingx_client_order_id,
    to_bingx_client_order_id,
)
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.ccxt.protection import bingx_protection_prefix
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
VENUE_CLIENT_ID = to_bingx_client_order_id(CLIENT_ORDER_ID)
NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
OPENED_MS = 1_796_500_000_000
POSITION_ID = "2130926237107884032"

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=1,
    platform_symbol="BTC/USDT:USDT",
)

BINGX_KEY = ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)

BINGX_MARKET: dict[str, Any] = {
    "id": "BTC-USDT",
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


def is_protection(entry: Mapping[str, Any]) -> bool:
    candidate = entry.get("clientOrderId")
    return isinstance(candidate, str) and candidate.startswith(bingx_protection_prefix(POSITION_ID))


class FakeBingXExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.markets = {"BTC/USDT:USDT": dict(BINGX_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.sandbox: list[bool] = []
        self.live: dict[str, dict[str, Any]] = {}
        self.done: list[dict[str, Any]] = []
        self.trades: list[Mapping[str, Any]] = []
        self.positions: list[Mapping[str, Any]] = []
        self._sequence = 0

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", None))

    async def close(self) -> None:
        self.calls.append(("close", None))

    def set_sandbox_mode(self, enabled: bool) -> None:
        self.sandbox.append(enabled)
        self.calls.append(("set_sandbox_mode", enabled))

    def amount_to_precision(self, symbol: str, amount: str) -> str:
        return str(amount)

    def price_to_precision(self, symbol: str, price: str) -> str:
        return str(price)

    def market(self, symbol: str) -> dict[str, Any]:
        return self.markets[symbol]

    async def fetch_balance(self) -> Any:
        self.calls.append(("fetch_balance", None))
        return {"VST": {"free": "1000", "used": "0", "total": "1000"}}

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
        venue_id = str(params.get("clientOrderId") or f"{self._sequence:032x}")
        timestamp = int(datetime.now(UTC).timestamp() * 1000)
        order_id = f"2130926{self._sequence:010d}"
        leg_price = params.get("stopLossPrice") or params.get("takeProfitPrice")
        if leg_price is not None:
            venue_type = (
                "STOP_MARKET" if params.get("stopLossPrice") is not None else "TAKE_PROFIT_MARKET"
            )
            stop_price = leg_price
        elif params.get("triggerPrice") is not None:
            venue_type = "TRIGGER_MARKET" if price is None else "TRIGGER_LIMIT"
            stop_price = params["triggerPrice"]
        else:
            venue_type = str(order_type).upper()
            stop_price = None
        entry = {
            "id": order_id,
            "clientOrderId": venue_id,
            "status": "open",
            "symbol": symbol,
            "type": order_type,
            "side": side,
            "price": price,
            "triggerPrice": stop_price,
            "amount": str(amount),
            "filled": "0",
            "remaining": str(amount),
            "timestamp": timestamp,
            "lastTradeTimestamp": 0,
            "info": {
                "orderId": int(order_id),
                "clientOrderID": venue_id,
                "symbol": "BTC-USDT",
                "type": venue_type,
                "side": str(side).upper(),
                "positionSide": "BOTH",
                "status": "PENDING",
                "origQty": str(amount),
                "price": "0" if price is None else str(price),
                "stopPrice": "" if stop_price is None else str(stop_price),
                "workingType": params.get("workingType") or "MARK_PRICE",
                "reduceOnly": bool(params.get("reduceOnly")),
                "positionId": 0,
                "time": timestamp,
                "updateTime": timestamp,
            },
        }
        self.live[venue_id] = entry
        return public(entry)

    async def fetch_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_order", (order_id, symbol)))
        for entry in (*self.live.values(), *self.done):
            if entry.get("id") == order_id:
                return public(entry)
        raise ccxt_errors.OrderNotFound(str(order_id))

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_open_orders", (symbol, since, limit)))
        return [
            public(entry)
            for entry in self.live.values()
            if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_orders", (symbol, since, limit)))
        entries = [*self.live.values(), *self.done]
        return [
            public(entry) for entry in entries if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", (symbol, since, limit)))
        return [dict(trade) for trade in self.trades]

    async def cancel_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("cancel_order", (order_id, symbol, params)))
        key = next(
            (key for key, entry in self.live.items() if entry.get("id") == order_id),
            None,
        )
        if key is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        entry = self.live.pop(key)
        info = dict(entry["info"])
        info["status"] = "CANCELED"
        entry["info"] = info
        entry["status"] = "canceled"
        self.done.append(entry)
        return {"id": order_id}

    async def swapV2PrivateGetTradeFillHistory(self, params: Any = None) -> Any:
        self.calls.append(("swapV2PrivateGetTradeFillHistory", params))
        symbol = (params or {}).get("symbol")
        rows = [dict(row) for row in self.trades if symbol is None or row.get("symbol") == symbol]
        return {"code": 0, "data": rows}


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeBingXExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeBingXExchange:
        instance = FakeBingXExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: Any) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=BINGX_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )


async def connected(
    factory: RecordingFactory, *capabilities: Any
) -> tuple[CcxtAdapter, FakeBingXExchange]:
    config = CcxtConfig(
        "bingx",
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
    monkeypatch.setattr(ccxt_async, "bingx", recording)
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
    entry: dict[str, Any] = {
        "id": POSITION_ID,
        "symbol": "BTC/USDT:USDT",
        "contracts": 0.5,
        "side": "long",
        "timestamp": OPENED_MS,
        "info": {
            "positionId": int(POSITION_ID),
            "symbol": "BTC-USDT",
            "positionAmt": "0.5",
            "entryPrice": "30000",
            "markPrice": "30000",
            "unRealizedProfit": "0",
            "cumRealised": "0",
            "marginType": "isolated",
            "leverage": "20",
            "positionSide": "BOTH",
        },
    }
    entry.update(overrides)
    return entry


def protection_placements(exchange: FakeBingXExchange) -> list[dict[str, Any]]:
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


async def test_demo_environment_uses_bingx_sandbox(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    assert exchange.sandbox == [True]


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


async def test_limit_order_sends_the_bingx_client_id(factory: RecordingFactory) -> None:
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
    assert params["clientOrderId"] == VENUE_CLIENT_ID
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


async def test_stop_limit_order_sends_trigger_and_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = exchange.calls[-1]
    order_type, price, params = arguments[1], arguments[4], arguments[-1]
    assert (order_type, price) == ("limit", "30000.1")
    assert params["triggerPrice"] == "31000"


async def test_client_id_round_trips_through_the_venue_echo(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    result = await adapter.place_order(make_order(OrderType.LIMIT))

    assert result.platform_order_id is not None
    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)
    assert found is not None
    assert found.platform_order_id == result.platform_order_id


# ---------------------------------------------------------------------------
# Lookup, cancel, recovery
# ---------------------------------------------------------------------------


async def test_cancel_order_reads_back_through_fetch_order(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    assert ("cancel_order", (placed.platform_order_id, "BTC/USDT:USDT", {})) in exchange.calls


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


def fill_row(order_id: str, **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "tradeId": 991,
        "orderId": int(order_id),
        "symbol": "BTC-USDT",
        "side": "BUY",
        "positionSide": "BOTH",
        "qty": "0.5",
        "price": "30000",
        "commission": "0.015",
        "commissionAsset": "VST",
        "realisedPNL": "0",
        "profit": "0",
        # The venue reports filledTime as an ISO-8601 string with offset.
        "filledTime": "2026-12-10T20:00:00.000+08:00",
        "clientOrderID": VENUE_CLIENT_ID,
    }
    row.update(overrides)
    return row


async def test_fetch_fills_joins_fill_history_to_the_client_id(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None
    exchange.trades.append(
        fill_row(placed.platform_order_id, filledTime=int(NOW.timestamp() * 1000))
    )

    fills = await adapter.fetch_fills(since=NOW)

    assert len(fills) == 1
    key = next(iter(fills))
    assert key == CLIENT_ORDER_ID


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
    exchange.positions = [make_position(contracts=0, side=None)]
    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, stop_loss=True)

    assert not [entry for entry in exchange.live.values() if is_protection(entry)]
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


async def test_stream_fill_without_venue_trade_id_gets_a_deterministic_id(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    entry = {
        "id": None,
        "symbol": "BTC/USDT:USDT",
        "order": "2130000000000000001",
        "type": "market",
        "side": "buy",
        "amount": 1.0,
        "price": 30000.0,
        "timestamp": 1_796_500_000_000,
        "info": {
            "i": "2130000000000000001",
            "S": "BUY",
            "T": 1_796_500_000_000,
            "p": "30000",
            "q": "1",
        },
    }

    fill = adapter._behavior.translate_stream_fill(
        entry, instrument=BTC_USDT_SWAP, client_order_id=CLIENT_ORDER_ID
    )

    assert fill.platform_fill_id == "bingx-2130000000000000001-BUY-1796500000000-30000-1"


def test_bingx_client_id_codec_round_trips() -> None:
    venue = to_bingx_client_order_id(CLIENT_ORDER_ID)
    assert len(venue) == 32
    assert from_bingx_client_order_id(venue) == CLIENT_ORDER_ID
    assert from_bingx_client_order_id("ute0123456789abcdef0t01234567") == (
        "ute0123456789abcdef0t01234567"
    )
