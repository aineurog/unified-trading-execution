"""GRVT linear swap adapter wiring against a scripted testnet venue.

The fake reproduces the shape the adapter depends on: one ``open_orders`` /
``order_history`` listing covering book (``0x0101...``) and algo
(``0x0103...``) id spaces, ``metadata.client_order_id`` echoing the numeric
client id verbatim, trigger orders reporting ``is_market`` with the trigger
only inside ``metadata.trigger.tpsl``, ``state.status`` carrying the raw
lifecycle (``PENDING``/``OPEN``/``FILLED``/``CANCELLED``/degenerate
``UNSPECIFIED`` for canceled algos), fills carrying ``client_order_id``
directly, positions reporting ``sub_account_id`` in ``info`` only, and
``close_position`` triggers as the position protection surface.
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
    from_grvt_client_order_id,
    to_grvt_client_order_id,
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
    OrderResolutionKind,
    OrderSubmissionIntent,
    OrderSubmissionState,
    TpSlAttachment,
    UnifiedOrder,
)

CLIENT_ORDER_ID = "6d1b345e-2821-40e2-ad83-4ecb18a06876"
VENUE_CLIENT_ID = to_grvt_client_order_id(CLIENT_ORDER_ID)
NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
INSTRUMENT = "BTC_USDT_Perp"
SYMBOL = "BTC/USDT:USDT"
SUB_ACCOUNT_ID = "4598563030918809"
POSITION_ID = f"{SUB_ACCOUNT_ID}:{SYMBOL}"
CREATE_NS = 1_798_112_000_000_000_000

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=Decimal("1"),
    platform_symbol=SYMBOL,
)

GRVT_KEY = ExchangeProfileKey("grvt", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)

GRVT_MARKET: dict[str, Any] = {
    "id": INSTRUMENT,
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

_UNIFIED_STATUS = {
    "PENDING": "pending",
    "OPEN": "open",
    "FILLED": "closed",
    "REJECTED": "rejected",
    "CANCELLED": "canceled",
}


def public(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in entry.items() if not key.startswith("_")}


def _unified_from_raw(row: Mapping[str, Any]) -> dict[str, Any]:
    """Convert one raw venue order row into the unified shape ccxt emits."""
    legs = row.get("legs") or []
    first = legs[0] if legs and isinstance(legs[0], Mapping) else {}
    metadata = row.get("metadata") or {}
    state = row.get("state") or {}
    traded_size = state.get("traded_size") or ["0"]
    create_ns = int(metadata.get("create_time") or 0)
    update_ns = int(state.get("update_time") or 0)
    status_raw = state.get("status")
    return {
        "id": row.get("order_id"),
        "clientOrderId": metadata.get("client_order_id") or None,
        "symbol": SYMBOL,
        "type": "market" if row.get("is_market") else "limit",
        "side": "buy" if first.get("is_buying_asset") else "sell",
        "price": first.get("limit_price"),
        "triggerPrice": None,
        "amount": first.get("size"),
        "filled": traded_size[0] if traded_size else "0",
        "remaining": None,
        "status": _UNIFIED_STATUS.get(str(status_raw), str(status_raw).lower()),
        "timestamp": create_ns // 1_000_000 if create_ns else None,
        "lastTradeTimestamp": None,
        "lastUpdateTimestamp": update_ns // 1_000_000 if update_ns else None,
        "timeInForce": "GTC",
        "postOnly": bool(row.get("post_only")),
        "reduceOnly": bool(row.get("reduce_only")),
        "info": dict(row),
    }


def _trigger_block(params: Mapping[str, Any], side: str) -> dict[str, Any] | None:
    """Build the venue trigger block the way ccxt's create_order does."""
    trigger_price = params.get("triggerPrice")
    if trigger_price is None:
        return None
    direction = params.get("triggerDirection")
    is_buy = side == "buy"
    if direction == "ascending":
        trigger_type = "STOP_LOSS" if is_buy else "TAKE_PROFIT"
    else:
        trigger_type = "TAKE_PROFIT" if is_buy else "STOP_LOSS"
    return {
        "trigger_type": trigger_type,
        "tpsl": {
            "trigger_by": str(params.get("triggerPriceType") or "LAST"),
            "trigger_price": str(trigger_price),
            "close_position": bool(params.get("closePosition")),
            "is_split_position": False,
        },
    }


def _raw_order(
    is_algo: bool,
    is_market: bool,
    side: str,
    amount: Any,
    price: Any,
    params: Mapping[str, Any],
    *,
    sequence: int,
    status: str = "OPEN",
) -> dict[str, Any]:
    """Build one raw venue order row in the space ``create_order`` routed to."""
    prefix = "0x0103" if is_algo else "0x0101"
    order_id = f"{prefix}{sequence:022x}"
    trigger = _trigger_block(params, side)
    row: dict[str, Any] = {
        "order_id": order_id,
        "sub_account_id": SUB_ACCOUNT_ID,
        "is_market": is_market,
        "time_in_force": "GOOD_TILL_TIME",
        "post_only": False,
        "reduce_only": bool(params.get("reduceOnly")),
        "legs": [
            {
                "instrument": INSTRUMENT,
                "size": str(amount),
                "limit_price": "0.0" if is_market else str(price),
                "is_buying_asset": side == "buy",
            }
        ],
        "metadata": {
            "client_order_id": str(params.get("clientOrderId") or ""),
            "create_time": str(CREATE_NS + sequence),
            "trigger": trigger
            or {
                "trigger_type": "UNSPECIFIED",
                "tpsl": {
                    "trigger_by": "UNSPECIFIED",
                    "trigger_price": "0.0",
                    "close_position": False,
                    "is_split_position": False,
                },
            },
        },
        "state": {
            "status": "PENDING" if is_algo else status,
            "reject_reason": "UNSPECIFIED",
            "book_size": [str(amount)],
            "traded_size": ["0.0"],
            "update_time": str(CREATE_NS + sequence),
            "avg_fill_price": ["0.0"],
        },
    }
    return row


class FakeGrvtExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.markets = {SYMBOL: dict(GRVT_MARKET)}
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

    async def fetch_balance(self) -> Any:
        self.calls.append(("fetch_balance", None))
        return {
            "free": {"USDT": 950.0},
            "used": {"USDT": 50.0},
            "total": {"USDT": 1000.0},
            "info": {
                "event_time": "1798110000000000000",
                "sub_account_id": SUB_ACCOUNT_ID,
                "margin_type": "SIMPLE_CROSS_MARGIN",
                "settle_currency": "USDT",
                "unrealized_pnl": "0.0",
                "total_equity": "1000.0",
                "initial_margin": "50.0",
                "maintenance_margin": "5.0",
                "available_balance": "950.0",
                "spot_balances": [{"currency": "USDT", "balance": "1000.0"}],
                "positions": [],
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
        is_algo = params.get("triggerPrice") is not None
        is_market = order_type == "market"
        raw = _raw_order(
            is_algo,
            is_market,
            str(side),
            amount,
            price,
            params,
            sequence=self._sequence,
        )
        entry = _unified_from_raw(raw)
        self.open_orders[raw["order_id"]] = entry
        return public(entry)

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_open_orders", (symbol, since, limit, params)))
        return [
            public(entry)
            for entry in self.open_orders.values()
            if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_orders", (symbol, since, limit, params)))
        return [
            public(entry)
            for entry in self.history
            if symbol is None or entry.get("symbol") == symbol
        ][: limit or len(self.history)]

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
        self.calls.append(("cancel_order", (order_id, symbol)))
        entry = self.open_orders.pop(str(order_id), None)
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        info = dict(entry["info"])
        state = dict(info.get("state") or {})
        state["status"] = "UNSPECIFIED" if str(entry["id"]).startswith("0x0103") else "CANCELLED"
        state["update_time"] = str(CREATE_NS + self._sequence + 1)
        state["book_size"] = []
        state["traded_size"] = []
        state["avg_fill_price"] = []
        info["state"] = state
        entry["info"] = info
        entry["status"] = "unspecified" if state["status"] == "UNSPECIFIED" else "canceled"
        self.history.append(entry)
        return public(entry)


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeGrvtExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeGrvtExchange:
        instance = FakeGrvtExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: Any) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=GRVT_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )


async def connected(
    factory: RecordingFactory, *capabilities: Any
) -> tuple[CcxtAdapter, FakeGrvtExchange]:
    config = CcxtConfig(
        "grvt",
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
    monkeypatch.setattr(ccxt_async, "grvt", recording)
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
        "event_time": "1798110000000000000",
        "sub_account_id": SUB_ACCOUNT_ID,
        "instrument": INSTRUMENT,
        "size": "0.1",
        "notional": "3000.0",
        "entry_price": "30000.0",
        "exit_price": "0.0",
        "mark_price": "30000.0",
        "unrealized_pnl": "0.0",
        "realized_pnl": "0.0",
        "total_pnl": "0.0",
        "roi": "0.0",
        "quote_index_price": "1.0",
        "est_liquidation_price": "0.0",
        "leverage": "10.0",
        "cumulative_fee": "0.0",
        "cumulative_realized_funding_payment": "0.0",
    }
    entry: dict[str, Any] = {
        "id": None,
        "symbol": SYMBOL,
        "timestamp": CREATE_NS // 1_000_000,
        "datetime": "2026-12-10T12:00:00.000Z",
        "lastUpdateTimestamp": CREATE_NS // 1_000_000,
        "contracts": 0.1,
        "side": "long",
        "entryPrice": 30000.0,
        "notional": 3000.0,
        "liquidationPrice": None,
        "leverage": 10.0,
        "marginMode": "cross",
        "initialMargin": None,
        "maintenanceMargin": None,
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


def is_protection(entry: Mapping[str, Any]) -> bool:
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return False
    metadata = info.get("metadata")
    if not isinstance(metadata, Mapping):
        return False
    client_order_id = metadata.get("client_order_id")
    return (
        isinstance(client_order_id, str)
        and client_order_id.strip().isdigit()
        and int(client_order_id) >= 2**63
    )


def protection_placements(exchange: FakeGrvtExchange) -> list[dict[str, Any]]:
    placements = []
    for name, arguments in exchange.calls:
        if name != "create_order" or not isinstance(arguments, tuple) or len(arguments) != 6:
            continue
        params = arguments[-1]
        if not isinstance(params, Mapping):
            continue
        client_order_id = str(params.get("clientOrderId") or "")
        if client_order_id.isdigit() and int(client_order_id) >= 2**63:
            placements.append(dict(params))
    return placements


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------


async def test_sandbox_environment_uses_set_sandbox_mode(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    assert exchange.sandbox == [True]


async def test_client_parameters_map_the_secret_to_private_key() -> None:
    parameters: dict[str, Any] = {"apiKey": "grvt-api-key", "secret": "0xabc123", "options": {}}
    adapter = CcxtAdapter(
        CcxtConfig(
            "grvt",
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
            environment=CcxtEnvironment.SANDBOX,
            account_mode="net",
        ),
        profile_registry=registry(),
    )
    adapter._behavior.client_parameters(parameters)

    assert parameters["privateKey"] == "0xabc123"
    assert "apiKey" not in parameters
    assert "secret" not in parameters
    assert parameters["options"]["grvtApiKey"] == "grvt-api-key"
    assert parameters["options"]["builderFee"] is False


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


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
    assert VENUE_CLIENT_ID.isdigit()
    assert result.status is OrderStatus.OPEN


async def test_market_order_omits_the_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET))

    _, arguments = exchange.calls[-1]
    assert arguments[1] == "market"
    assert arguments[4] is None


async def test_limit_ioc_and_fok_pass_the_time_in_force(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.LIMIT, time_in_force=TimeInForce.IOC))
    await adapter.place_order(make_order(OrderType.LIMIT, time_in_force=TimeInForce.FOK))

    creates = [arguments for name, arguments in exchange.calls if name == "create_order"]
    assert creates[0][-1]["timeInForce"] == "IOC"
    assert creates[1][-1]["timeInForce"] == "FOK"


async def test_stop_order_carries_trigger_price_and_direction(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    placed = await adapter.place_order(make_order(OrderType.STOP))

    _, arguments = exchange.calls[-1]
    order_type, price, params = arguments[1], arguments[4], arguments[-1]
    assert (order_type, price) == ("market", None)
    assert params["triggerPrice"] == "31000"
    assert params["triggerDirection"] == "ascending"
    assert placed.platform_order_id is not None
    assert placed.platform_order_id in exchange.open_orders
    # The venue reports a resting trigger as PENDING in the algo space.
    entry = exchange.open_orders[placed.platform_order_id]
    assert entry["info"]["metadata"]["trigger"]["trigger_type"] == "STOP_LOSS"
    assert entry["info"]["state"]["status"] == "PENDING"


async def test_stop_limit_carries_the_resting_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = exchange.calls[-1]
    order_type, price, params = arguments[1], arguments[4], arguments[-1]
    assert (order_type, price) == ("limit", "30000.1")
    assert params["triggerPrice"] == "31000"


async def test_gtc_market_and_stop_restrictions(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(UnsupportedOrderTypeError):
        await adapter.place_order(make_order(OrderType.STOP, time_in_force=TimeInForce.IOC))


async def test_client_id_round_trips_through_the_listing_echo(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    result = await adapter.place_order(make_order(OrderType.LIMIT))

    assert result.platform_order_id is not None
    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)
    assert found is not None
    assert found.platform_order_id == result.platform_order_id


async def test_client_id_codec_is_a_deterministic_uint64() -> None:
    venue = to_grvt_client_order_id(CLIENT_ORDER_ID)
    assert venue.isdigit()
    assert int(venue) <= 2**64 - 1
    assert to_grvt_client_order_id(CLIENT_ORDER_ID) == venue
    # The venue cannot carry the 128 bit id, so echoes stay verbatim; the
    # behavior's session map is what restores the UUID on reads.
    assert from_grvt_client_order_id(venue) == venue
    # Numeric ids already in range pass through; out of range rejects.
    assert to_grvt_client_order_id("880101") == "880101"
    with pytest.raises(InvalidOrderError):
        to_grvt_client_order_id("18446744073709551616")
    with pytest.raises(InvalidOrderError):
        to_grvt_client_order_id("not-a-uuid")


# ---------------------------------------------------------------------------
# Lookup, cancel, recovery
# ---------------------------------------------------------------------------


async def test_cancel_order_cancels_by_the_algo_agnostic_order_id(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    assert ("cancel_order", (placed.platform_order_id, SYMBOL)) in exchange.calls


async def test_cancel_trigger_uses_the_algo_order_id(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.STOP))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    assert cancelled.platform_order_id == placed.platform_order_id
    assert ("cancel_order", (placed.platform_order_id, SYMBOL)) in exchange.calls


async def test_cancelled_trigger_reads_back_as_cancelled_despite_unspecified(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    await adapter.place_order(make_order(OrderType.STOP))

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)
    assert found is not None
    assert found.status is OrderStatus.CANCELLED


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

FILL_MS = int(NOW.timestamp() * 1000)


def fill_row(order_id: str, **overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "id": "65424692-2",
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
        "info": {
            "trade_id": "65424692-2",
            "order_id": order_id,
            "client_order_id": VENUE_CLIENT_ID,
            "instrument": INSTRUMENT,
            "event_time": "1798110000000000000",
        },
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


async def test_fetch_fills_joins_an_algo_fill_by_client_order_id(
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


# ---------------------------------------------------------------------------
# Streams
# ---------------------------------------------------------------------------


async def test_stream_position_uses_the_synthesized_leg_id(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    position = adapter._behavior.translate_stream_position(
        make_position(), instrument=BTC_USDT_SWAP, fallback_time=NOW
    )

    assert position.position_id == POSITION_ID
    assert position.opened_at is None


async def test_stream_fill_files_under_the_session_uuid(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)
    await adapter.place_order(make_order(OrderType.MARKET))

    trade = fill_row("0x0101010503deadbeef00000000000000")
    resolved = adapter._behavior.resolve_fill_client_order_id(trade, {})

    assert resolved == CLIENT_ORDER_ID


async def test_stream_fill_with_unknown_venue_id_keeps_the_venue_cid(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    trade = fill_row("0x0101010503deadbeef00000000000000")
    trade["info"]["client_order_id"] = "99999999999999999999"
    resolved = adapter._behavior.resolve_fill_client_order_id(trade, {})

    assert resolved == "99999999999999999999"


# ---------------------------------------------------------------------------
# Balance normalization
# ---------------------------------------------------------------------------


async def test_fetch_balance_rebuilds_the_settle_margin_maps(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    balances = await adapter.fetch_balances()

    usdt = balances.get("USDT")
    assert usdt is not None
    assert Decimal(str(usdt.free)) == Decimal("950")
    assert Decimal(str(usdt.used)) == Decimal("50")
    assert Decimal(str(usdt.total)) == Decimal("1000")


# ---------------------------------------------------------------------------
# Position identity
# ---------------------------------------------------------------------------


async def test_position_identity_is_subaccount_and_symbol(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    positions = await adapter.fetch_positions()

    assert len(positions) == 1
    position = positions[0]
    assert position.position_id == POSITION_ID
    assert position.opened_at is None
    assert position.quantity == Decimal("0.1")


# ---------------------------------------------------------------------------
# Position protection
# ---------------------------------------------------------------------------


async def test_protection_places_a_sized_reduce_only_trigger(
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
    assert params["triggerPrice"] == "28000"
    assert params["triggerDirection"] == "descending"
    # The venue rejects close_position orders from API clients (2117), so
    # legs are sized reduce only triggers with the protection high bit id.
    assert "closePosition" not in params
    assert params["reduceOnly"] is True
    assert int(str(params["clientOrderId"])) >= 2**63
    _, arguments = [call for call in exchange.calls if call[0] == "create_order"][-1]
    assert arguments[2] == "sell"

    read = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is None
    assert read[1] is not None and read[1].trigger_price == Decimal("28000")
    assert await adapter.fetch_open_orders() == {}


async def test_protection_is_idempotent_for_an_unchanged_request(
    factory: RecordingFactory,
) -> None:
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
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    assert len(protection_placements(exchange)) == 1


async def test_protection_reprice_replaces_only_the_changed_side(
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
    tp_id = next(
        entry["id"]
        for entry in exchange.open_orders.values()
        if is_protection(entry)
        and entry["info"]["metadata"]["trigger"]["trigger_type"] == "TAKE_PROFIT"
    )
    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("27000")),
    )

    read = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("35000")
    assert read[1] is not None and read[1].trigger_price == Decimal("27000")
    # The unchanged take profit leg kept its resting order.
    assert tp_id in exchange.open_orders
    assert len(protection_placements(exchange)) == 3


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
    exchange.positions = [make_position(size="0", contracts=0.0, side=None)]
    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, stop_loss=True)

    assert not [entry for entry in exchange.open_orders.values() if is_protection(entry)]
    assert await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID) is None


async def test_missing_position_raises_not_found(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(OrderNotFoundError):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            POSITION_ID,
            stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
        )


async def test_user_trigger_orders_stay_out_of_the_order_mirror(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    # The close-position leg is protection, never a user order.
    assert await adapter.fetch_open_orders() == {}
