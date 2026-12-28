"""Bitfinex linear swap adapter wiring against a scripted paper venue.

The fake reproduces the shape the adapter depends on: order rows are
positional lists with ``cid`` at index 2, remaining/original amounts at 6/7,
the raw type at 8, flags at 12, the lifecycle text at 13, and price/average
at 16/17; trade rows carry ``cid`` at index 11; position rows carry the
stable position id at index 11 and ``mts_create`` at 12. ccxt leaves
``filled`` unset and ``clientOrderId`` absent on stream pushes, so the
behavior normalizes every entry from the raw row.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import ccxt.async_support as ccxt_async
import pytest

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.orders import (
    from_bitfinex_client_order_id,
    to_bitfinex_client_order_id,
)
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.errors import (
    InvalidOrderError,
    OrderNotFoundError,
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
    OrderSubmissionIntent,
    OrderSubmissionState,
    UnifiedOrder,
)

CLIENT_ORDER_ID = "6d1b345e-2821-40e2-ad83-4ecb18a06876"
VENUE_CLIENT_ID = to_bitfinex_client_order_id(CLIENT_ORDER_ID)
NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
INSTRUMENT_ID = "tTESTBTCF0:TESTUSDTF0"
SYMBOL = "TESTBTC/TESTUSDTF0:TESTUSDTF0"
POSITION_ID = "196315084"
CREATE_MS = 1_798_112_000_000

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=Decimal("1"),
    platform_symbol=SYMBOL,
)

BITFINEX_KEY = ExchangeProfileKey("bitfinex", CcxtMarketType.SWAP, "linear", CcxtEnvironment.LIVE)

BITFINEX_MARKET: dict[str, Any] = {
    "id": INSTRUMENT_ID,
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
    "precision": {"amount": 0.001, "price": 0.1},
    "limits": {"amount": {"min": 0.001, "max": None}, "price": {"min": None, "max": None}},
}


def _order_row(
    order_id: int,
    *,
    cid: Any = None,
    symbol: str = INSTRUMENT_ID,
    remaining: float = 0.5,
    original: float = 0.5,
    order_type: str = "LIMIT",
    flags: int = 0,
    status: str = "ACTIVE",
    price: float = 30000.0,
    average: float = 0.0,
    mts: int = CREATE_MS,
) -> list[Any]:
    """Build one raw venue order row in the positional list shape."""
    return [
        order_id,  # 0 id
        None,  # 1 group id
        cid,  # 2 client order id
        symbol,  # 3 market id
        mts,  # 4 created ms
        mts,  # 5 updated ms
        remaining,  # 6 amount remaining
        original,  # 7 original amount
        order_type,  # 8 type
        None,  # 9 type_prev
        None,  # 10 tif mts
        None,  # 11 placeholder
        flags,  # 12 flags
        status,  # 13 status
        None,  # 14
        None,  # 15
        price,  # 16 price / trigger price
        average,  # 17 average price
        0,  # 18 trailing price
        0,  # 19 aux limit price
        None,
        None,
        None,
        0,
        0,
        None,
        None,
        None,
        "API>BFX",
        None,
        None,
        {"source": "api"},
    ]


def _trade_row(
    trade_id: int,
    *,
    order_id: int = 0,
    cid: Any = None,
    amount: float = 0.5,
    price: float = 30000.0,
    mts: int = CREATE_MS,
) -> list[Any]:
    """Build one private trade row; ``cid`` sits at index 11."""
    return [
        trade_id,
        INSTRUMENT_ID,
        mts,
        order_id,
        amount,
        price,
        "LIMIT",
        price,
        -1,
        None,
        None,
        cid,
    ]


def _position_row(
    *,
    amount: float = 0.5,
    position_id: int = int(POSITION_ID),
    status: str = "ACTIVE",
    mts: int = CREATE_MS,
) -> list[Any]:
    return [
        INSTRUMENT_ID,  # 0 symbol
        status,  # 1 status
        amount,  # 2 amount (signed)
        30000.0,  # 3 base price
        0,  # 4 margin funding
        0,  # 5 margin funding type
        0.0,  # 6 unrealized pnl
        0.0,  # 7 pnl percent
        0.0,  # 8 liquidation price
        10.0,  # 9 leverage
        None,  # 10
        position_id,  # 11 position id
        mts,  # 12 mts_create
        mts,  # 13 mts_update
        None,
        0,
        None,
        0,
        0,
        {"reason": "TRADE"},
    ]


def _unified_order(row: list[Any]) -> dict[str, Any]:
    """Convert one raw order row into the unified shape ccxt emits."""
    signed = row[7]
    status_text = str(row[13] or "")
    status = "open"
    if status_text.startswith("EXECUTED"):
        status = "closed"
    elif "CANCELED" in status_text or status_text.startswith("RSN"):
        status = "canceled"
    return {
        "id": str(row[0]),
        "clientOrderId": str(row[2]) if isinstance(row[2], int) else None,
        "symbol": SYMBOL,
        "type": "limit",
        "side": "buy" if float(signed) > 0 else "sell",
        "price": row[16],
        "triggerPrice": None,
        "amount": abs(float(signed)),
        "filled": None,
        "remaining": abs(float(row[6])),
        "status": status,
        "timestamp": int(row[5]),
        "lastTradeTimestamp": None,
        "lastUpdateTimestamp": int(row[5]),
        "timeInForce": "GTC",
        "postOnly": False,
        "reduceOnly": bool(row[12] & 1024),
        "info": row,
    }


def _unified_position(row: list[Any]) -> dict[str, Any]:
    amount = float(row[2])
    return {
        "id": str(row[11]),
        "symbol": SYMBOL,
        "timestamp": int(row[12]),
        "datetime": "2026-12-10T12:00:00.000Z",
        "lastUpdateTimestamp": int(row[13]),
        "contracts": None,
        "side": "long" if amount > 0 else "short",
        "entryPrice": row[3],
        "notional": amount,
        "liquidationPrice": row[8],
        "leverage": row[9],
        "marginMode": "isolated",
        "initialMargin": None,
        "maintenanceMargin": None,
        "unrealizedPnl": row[6],
        "realizedPnl": None,
        "percentage": row[7],
        "contractSize": None,
        "info": row,
    }


def _unified_trade(row: list[Any]) -> dict[str, Any]:
    amount = float(row[4])
    return {
        "id": str(row[0]),
        "order": str(row[3]),
        "symbol": SYMBOL,
        "timestamp": int(row[2]),
        "datetime": "2026-12-10T12:00:00.000Z",
        "type": "limit",
        "side": "buy" if amount > 0 else "sell",
        "price": row[5],
        "amount": abs(amount),
        "cost": None,
        "fee": None,
        "info": row,
    }


def is_protection(entry: Mapping[str, Any]) -> bool:
    """Whether a unified order entry carries a protection cid."""
    info = entry.get("info")
    if not isinstance(info, list) or len(info) <= 2:
        return False
    raw_cid = info[2]
    return isinstance(raw_cid, int) and raw_cid >= 2**44


class FakeBitfinexExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.markets = {SYMBOL: dict(BITFINEX_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.sandbox: list[bool] = []
        self.open_orders: dict[str, dict[str, Any]] = {}
        self.history: list[dict[str, Any]] = []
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

    async def fetch_balance(self, params: Any = None) -> Any:
        self.calls.append(("fetch_balance", params))
        return {
            "free": {"USDT": 950.0},
            "used": {"USDT": 0.0},
            "total": {"USDT": 950.0},
            "info": [["margin", "TESTUSDTF0", 950.0, 0, 950.0, None, None]],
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
        order_id = 252000000000 + self._sequence
        cid = params.get("clientOrderId")
        trigger = params.get("triggerPrice")
        row_type = str(order_type).upper()
        if trigger is not None:
            row_type = "STOP"
        signed = float(amount) if side == "buy" else -float(amount)
        row = _order_row(
            order_id,
            cid=cid,
            remaining=signed,
            original=signed,
            order_type=row_type,
            flags=1024 if params.get("reduceOnly") else 0,
            status="ACTIVE",
            price=float(trigger) if trigger is not None else float(price or 0),
            mts=CREATE_MS + self._sequence,
        )
        entry = _unified_order(row)
        self.open_orders[str(order_id)] = entry
        return entry

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_open_orders", (symbol, since, limit, params)))
        return [
            dict(entry)
            for entry in self.open_orders.values()
            if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_closed_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_closed_orders", (symbol, since, limit, params)))
        return [
            dict(entry) for entry in self.history if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", (symbol, since, limit, params)))
        return [dict(trade) for trade in self.trades]

    async def cancel_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("cancel_order", (order_id, symbol)))
        entry = self.open_orders.pop(str(order_id), None)
        if entry is None:
            from ccxt.base import errors as ccxt_errors

            raise ccxt_errors.OrderNotFound(str(order_id))
        info = list(entry["info"])
        info[6] = info[7]
        info[13] = "CANCELED"
        info[5] = CREATE_MS + self._sequence + 1
        entry["info"] = info
        entry["status"] = "canceled"
        self.history.append(entry)
        return entry


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeBitfinexExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeBitfinexExchange:
        instance = FakeBitfinexExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: Any) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=BITFINEX_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )


async def connected(
    factory: RecordingFactory, *capabilities: Any
) -> tuple[CcxtAdapter, FakeBitfinexExchange]:
    config = CcxtConfig(
        "bitfinex",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.LIVE,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry(*capabilities))
    await adapter.connect()
    return adapter, factory.instances[0]


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "bitfinex", recording)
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
    if order_type is OrderType.STOP:
        stop_price = Decimal("31000") if side is OrderSide.BUY else Decimal("29000")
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


def make_position(amount: float = 0.5) -> dict[str, Any]:
    return _unified_position(_position_row(amount=amount))


# ---------------------------------------------------------------------------
# Client id codec
# ---------------------------------------------------------------------------


def test_uuid_maps_below_the_protection_flag() -> None:
    venue_id = to_bitfinex_client_order_id(CLIENT_ORDER_ID)
    assert venue_id.isdigit()
    assert int(venue_id) < 2**44


def test_protection_id_carries_the_flag_bit() -> None:
    venue_id = to_bitfinex_client_order_id("ute0123456789abcdef0t12345678")
    assert 2**44 <= int(venue_id) < 2**45


def test_numeric_id_in_range_passes_through() -> None:
    assert to_bitfinex_client_order_id("920001") == "920001"
    assert to_bitfinex_client_order_id(str(2**44 - 1)) == str(2**44 - 1)


def test_numeric_id_in_the_protection_band_is_rejected() -> None:
    # ``[2**44, 2**45]`` is reserved for owned protection legs; a regular
    # numeric id there would echo back misclassified.
    with pytest.raises(InvalidOrderError):
        to_bitfinex_client_order_id(str(2**44))
    with pytest.raises(InvalidOrderError):
        to_bitfinex_client_order_id(str(2**45))


def test_venue_id_is_a_valid_unified_client_order_id() -> None:
    assert from_bitfinex_client_order_id(VENUE_CLIENT_ID) == VENUE_CLIENT_ID


# ---------------------------------------------------------------------------
# Connection and placement
# ---------------------------------------------------------------------------


async def test_live_environment_needs_no_sandbox_call(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)
    assert exchange.sandbox == []


async def test_balance_is_scoped_to_the_margin_wallet(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    await adapter.fetch_balances()
    balance_calls = [arguments for name, arguments in exchange.calls if name == "fetch_balance"]
    assert balance_calls == [{"type": "derivatives"}]


async def test_instrument_spec_uses_tick_size_precision(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    spec = await adapter.fetch_instrument_spec(BTC_USDT_SWAP)

    assert spec.tick_size == Decimal("0.1")
    assert spec.lot_size == Decimal("0.001")


async def test_instrument_spec_resolves_significant_digits(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.precisionMode = 3  # ccxt SIGNIFICANT_DIGITS
    exchange.markets[SYMBOL]["precision"] = {"amount": 8, "price": 5}

    spec = await adapter.fetch_instrument_spec(BTC_USDT_SWAP)

    # Last price 30000 has 5 digits before the point, so 5 significant
    # digits leave no decimals; amounts stay at 8 decimal places.
    assert spec.tick_size == Decimal("1")
    assert spec.lot_size == Decimal("0.00000001")
    assert spec.qty_precision == 8


async def test_stream_balance_drops_currencies_without_free(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    # ccxt merges the whole margin wallet into each ``wu`` resolution, so a
    # currency the venue did not price carries ``free=None`` and would
    # otherwise reject the entire snapshot in ``parse_balances``.
    entry = {
        "TESTUSD": {"free": 10000.0, "used": 0.0, "total": 10000.0},
        "TESTUSDTF0": {"free": None, "used": None, "total": 9999.898},
        "free": {"TESTUSD": 10000.0, "TESTUSDTF0": None},
        "used": {"TESTUSD": "0.0", "TESTUSDTF0": None},
        "total": {"TESTUSD": 10000.0, "TESTUSDTF0": 9999.898},
        "info": [0, "wu", ["margin", "TESTUSD", 10000, 0, 10000, None, None]],
    }

    normalized = adapter._behavior.normalize_balance_entry(entry)

    assert set(normalized["total"]) == {"TESTUSD"}
    assert normalized["used"] == {"TESTUSD": "0.0"}


async def test_stream_balance_snapshot_without_available_is_emptied(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    # The ``ws`` subscribe snapshot never computes ``available``; every
    # currency is dropped rather than publishing free=total guesses.
    entry = {
        "TESTUSD": {"free": None, "used": None, "total": 10000.0},
        "free": {"TESTUSD": None},
        "used": {"TESTUSD": None},
        "total": {"TESTUSD": 10000.0},
        "info": [0, "ws", [["margin", "TESTUSD", 10000, 0, None, None, None]]],
    }

    normalized = adapter._behavior.normalize_balance_entry(entry)

    assert normalized["total"] == {}
    assert normalized["free"] == {}


async def test_instrument_spec_sub_unit_price_keeps_decimals(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.precisionMode = 3
    exchange.markets[SYMBOL]["precision"] = {"amount": 8, "price": 5}

    async def sub_unit_ticker(symbol: Any = None) -> Any:
        return {"symbol": symbol, "last": 0.5, "info": {}}

    exchange.fetch_ticker = sub_unit_ticker  # type: ignore[method-assign]

    spec = await adapter.fetch_instrument_spec(BTC_USDT_SWAP)

    # 0.5 has one digit before the point: 5 significant digits -> 5 decimals.
    assert spec.tick_size == Decimal("0.00001")


async def test_limit_order_sends_the_numeric_client_id(factory: RecordingFactory) -> None:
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


async def test_build_order_request_registers_the_stream_cid(
    factory: RecordingFactory,
) -> None:
    """A stream row arriving before the create reply still resolves the UUID."""
    adapter, _ = await connected(factory)

    adapter._behavior.build_order_request(
        make_order(OrderType.LIMIT),
        symbol=SYMBOL,
        amount="0.5",
        price="30000.1",
        stop_price=None,
    )

    row = _order_row(252999999999, cid=int(VENUE_CLIENT_ID))
    record = adapter._behavior.translate_stream_order(
        _unified_order(row), instrument=BTC_USDT_SWAP, fallback_time=NOW
    )

    assert record is not None
    assert record.client_order_id == CLIENT_ORDER_ID


async def test_market_order_omits_the_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET))

    _, arguments = exchange.calls[-1]
    assert arguments[1:5] == ("market", "buy", "0.5", None)


async def test_stop_order_sends_trigger_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP))

    _, arguments = exchange.calls[-1]
    _, order_type, side, _, price, params = arguments
    assert (order_type, side, price) == ("market", "buy", None)
    assert params["triggerPrice"] == "31000"


async def test_ioc_limit_maps_to_the_venue_order_type(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.LIMIT, time_in_force=TimeInForce.IOC))

    _, arguments = exchange.calls[-1]
    params = arguments[-1]
    assert params["timeInForce"] == "IOC"


async def test_stop_limit_is_rejected(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    order = UnifiedOrder(
        instrument=BTC_USDT_SWAP,
        order_type=OrderType.STOP_LIMIT,
        side=OrderSide.BUY,
        quantity=Decimal("0.5"),
        time_in_force=TimeInForce.GTC,
        client_order_id=CLIENT_ORDER_ID,
        price=Decimal("30000.1"),
        stop_price=Decimal("31000"),
    )
    with pytest.raises(UnsupportedOrderTypeError):
        await adapter.place_order(order)


async def test_reduce_only_sets_the_venue_flag(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    order = UnifiedOrder(
        instrument=BTC_USDT_SWAP,
        order_type=OrderType.LIMIT,
        side=OrderSide.SELL,
        quantity=Decimal("0.5"),
        time_in_force=TimeInForce.GTC,
        client_order_id=CLIENT_ORDER_ID,
        price=Decimal("30000.1"),
        reduce_only=True,
    )

    await adapter.place_order(order)

    _, arguments = exchange.calls[-1]
    assert arguments[-1]["reduceOnly"] is True


# ---------------------------------------------------------------------------
# Order reads and cancel
# ---------------------------------------------------------------------------


async def test_get_order_by_client_id_reads_the_open_listing(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.platform_order_id is not None
    assert exchange.calls[-1][0] == "fetch_open_orders"


async def test_cancel_order_moves_the_row_to_history(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))

    result = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert result.status is OrderStatus.CANCELLED
    assert placed.platform_order_id not in exchange.open_orders
    assert any(entry["info"][0] == int(placed.platform_order_id) for entry in exchange.history)


async def test_cancel_unknown_order_raises(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    with pytest.raises(OrderNotFoundError):
        await adapter.cancel_order(CLIENT_ORDER_ID)


async def test_recover_order_finds_the_resting_order(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))

    resolution = await adapter.recover_order(recovery_context(submitted_at=datetime.now(UTC)))

    assert resolution.result is not None
    assert resolution.result.status is OrderStatus.OPEN


# ---------------------------------------------------------------------------
# Positions
# ---------------------------------------------------------------------------


async def test_positions_patch_contracts_from_the_raw_row(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position(0.5)]

    positions = await adapter.fetch_positions()

    assert len(positions) == 1
    position = positions[0]
    assert position.position_id == POSITION_ID
    assert position.quantity == Decimal("0.5")


async def test_positions_skip_flat_rows(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position(0.0)]

    assert await adapter.fetch_positions() == []


async def test_short_position_reports_a_negative_quantity(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position(-0.5)]

    positions = await adapter.fetch_positions()

    assert len(positions) == 1
    assert positions[0].quantity == Decimal("-0.5")


# ---------------------------------------------------------------------------
# Fills
# ---------------------------------------------------------------------------


async def test_fills_join_through_the_trade_cid(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    order_id = int(placed.platform_order_id or "0")
    exchange.trades = [
        _unified_trade(_trade_row(2036208043, order_id=order_id, cid=int(VENUE_CLIENT_ID)))
    ]

    fills = await adapter.fetch_fills()

    assert CLIENT_ORDER_ID in fills
    assert fills[CLIENT_ORDER_ID][0].fill_quantity == Decimal("0.5")


async def test_fills_remap_unknown_venue_cids(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.trades = [_unified_trade(_trade_row(2036208044, order_id=999, cid=123456789))]

    fills = await adapter.fetch_fills()

    assert "123456789" in fills


# ---------------------------------------------------------------------------
# Protection
# ---------------------------------------------------------------------------


def protection_placements(exchange: FakeBitfinexExchange) -> list[dict[str, Any]]:
    placements = []
    for name, arguments in exchange.calls:
        if name != "create_order" or not isinstance(arguments, tuple):
            continue
        params = arguments[-1]
        if isinstance(params, Mapping):
            cid = params.get("clientOrderId")
            if isinstance(cid, int) and cid >= 2**44:
                placements.append(dict(params))
    return placements


async def test_protection_places_owned_reduce_only_legs(
    factory: RecordingFactory,
) -> None:
    from unified_trading_execution.ccxt.profiles import ProfileCapability
    from unified_trading_execution.types.order import TpSlAttachment

    adapter, exchange = await connected(factory, ProfileCapability.PROTECTION)
    exchange.positions = [make_position(0.5)]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    placements = protection_placements(exchange)
    assert len(placements) == 2
    kinds = sorted("sl" if "triggerPrice" in params else "tp" for params in placements)
    assert kinds == ["sl", "tp"]
    for params in placements:
        assert params["reduceOnly"] is True

    read = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("35000")
    assert read[1] is not None and read[1].trigger_price == Decimal("28000")

    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, take_profit=True, stop_loss=True)
    assert await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID) == (None, None)
    assert protection_placements(exchange) and not [
        entry for entry in exchange.open_orders.values() if is_protection(entry)
    ]


async def test_filled_protection_leg_cancels_the_sibling(
    factory: RecordingFactory,
) -> None:
    """A terminal protection fill drops the resting sibling on a flat book."""
    import asyncio

    from unified_trading_execution.ccxt.profiles import ProfileCapability
    from unified_trading_execution.types.order import TpSlAttachment

    adapter, exchange = await connected(factory, ProfileCapability.PROTECTION)
    exchange.positions = [make_position(0.5)]
    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    legs = [entry for entry in exchange.open_orders.values() if is_protection(entry)]
    assert len(legs) == 2
    fired = next(entry for entry in legs if entry["info"][8] == "STOP")

    # The venue executes the stop leg and reports the position flat; the
    # resting take profit leg is the orphan the cleanup must cancel.
    fired["info"][6] = 0.0
    fired["info"][13] = "EXECUTED @ 28000.0(-0.5)"
    fired["status"] = "closed"
    exchange.open_orders.pop(str(fired["id"]))
    exchange.positions = []

    adapter._behavior.note_stream_order(fired)

    for _ in range(60):
        await asyncio.sleep(0.05)
        if not [entry for entry in exchange.open_orders.values() if is_protection(entry)]:
            break
    assert not [entry for entry in exchange.open_orders.values() if is_protection(entry)]


async def test_filled_protection_leg_keeps_sibling_while_position_open(
    factory: RecordingFactory,
) -> None:
    """A partial fill that leaves the position open keeps both legs."""
    import asyncio

    from unified_trading_execution.ccxt.profiles import ProfileCapability
    from unified_trading_execution.types.order import TpSlAttachment

    adapter, exchange = await connected(factory, ProfileCapability.PROTECTION)
    exchange.positions = [make_position(0.5)]
    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    legs = [entry for entry in exchange.open_orders.values() if is_protection(entry)]
    fired = next(entry for entry in legs if entry["info"][8] == "STOP")
    fired["info"][6] = 0.0
    fired["info"][13] = "EXECUTED @ 28000.0(-0.5)"
    fired["status"] = "closed"
    exchange.open_orders.pop(str(fired["id"]))

    adapter._behavior.note_stream_order(fired)

    await asyncio.sleep(1.5)
    assert len([entry for entry in exchange.open_orders.values() if is_protection(entry)]) == 1
