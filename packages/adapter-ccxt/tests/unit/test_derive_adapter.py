"""Derive linear swap adapter wiring against a scripted testnet venue.

The fake reproduces the shape the adapter depends on: regular open orders,
resting trigger orders, and terminal history are three separate listings;
``get_order`` only serves open regular orders so lookups scan the listings;
the client id echoes as ``label`` in 32 hex form; every private call carries
an explicit ``subaccount_id``; market orders sign ``limit_price`` as a
worst price bound; and position protection is owned reduce only trigger legs
carrying deterministic ``ute<hash>`` labels.
"""

from __future__ import annotations

import time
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
    from_derive_client_order_id,
    to_derive_client_order_id,
)
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.ccxt.protection import derive_protection_prefix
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
VENUE_CLIENT_ID = to_derive_client_order_id(CLIENT_ORDER_ID)
NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
SUBACCOUNT_ID = 9001
POSITION_ID = f"{SUBACCOUNT_ID}:BTC/USDT:USDT"

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=1,
    platform_symbol="BTC/USDT:USDT",
)

DERIVE_KEY = ExchangeProfileKey("derive", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)

DERIVE_MARKET: dict[str, Any] = {
    "id": "BTC-PERP",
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
    "precision": {"amount": 0.001, "price": 0.01},
    "limits": {"amount": {"min": 0.001, "max": None}, "price": {"min": None, "max": None}},
    "info": {
        "instrument_name": "BTC-PERP",
        "instrument_type": "perp",
        "risk_universe_id": 1,
        "base_asset_address": "0x0000000000000000000000000000000000000001",
        "base_asset_sub_id": 0,
    },
}


def public(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in entry.items() if not key.startswith("_")}


def is_protection(entry: Mapping[str, Any]) -> bool:
    candidate = entry.get("clientOrderId")
    return isinstance(candidate, str) and candidate.startswith(
        derive_protection_prefix(POSITION_ID)
    )


class FakeDeriveExchange:
    rateLimit = 50
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.markets = {"BTC/USDT:USDT": dict(DERIVE_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.sandbox: list[bool] = []
        self.live: dict[str, dict[str, Any]] = {}
        self.triggers: dict[str, dict[str, Any]] = {}
        self.done: list[dict[str, Any]] = []
        self.trades: list[Mapping[str, Any]] = []
        self.positions: list[Mapping[str, Any]] = []
        self.balance_response: Mapping[str, Any] | None = None
        self.history_lag = False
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
        if self.balance_response is not None:
            return self.balance_response
        return {"USDC": {"free": "1000", "used": "0", "total": "1000"}}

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
        order_id = f"f690dfc9-5b9c-4f62-a2b0-3f6ba502f2f{self._sequence:02x}"
        timestamp = int(datetime.now(UTC).timestamp() * 1000)

        trigger_price = (
            params.get("triggerPrice")
            or params.get("stopPrice")
            or params.get("trigger_price")
            or params.get("stopLossPrice")
        )
        take_profit = params.get("takeProfitPrice")
        if take_profit is not None:
            trigger_type = "takeprofit"
            trigger_value = take_profit
        elif trigger_price is not None:
            trigger_type = "stoploss"
            trigger_value = trigger_price
        else:
            trigger_type = None
            trigger_value = None

        info: dict[str, Any] = {
            "subaccount_id": params.get("subaccount_id"),
            "order_id": order_id,
            "instrument_name": "BTC-PERP",
            "direction": str(side).lower(),
            "label": venue_id,
            "amount": str(amount),
            "average_price": "0",
            "filled_amount": "0",
            "creation_timestamp": timestamp,
            "last_update_timestamp": timestamp,
            "limit_price": "0" if price is None else str(price),
            "order_status": "untriggered" if trigger_type else "open",
            "order_type": str(order_type).lower(),
            "time_in_force": "gtc",
            "trigger_type": trigger_type,
            "trigger_price": None if trigger_value is None else str(trigger_value),
            "trigger_price_type": None if trigger_type is None else "mark",
            "order_fee": "0",
            "max_fee": "100",
            "reduce_only": bool(params.get("reduceOnly")),
            "signature_expiry_sec": params.get("signature_expiry_sec"),
        }
        entry: dict[str, Any] = {
            "id": order_id,
            "clientOrderId": venue_id,
            "status": "open",
            "symbol": symbol,
            "type": order_type,
            "side": side,
            "price": price,
            "amount": str(amount),
            "filled": "0",
            "timestamp": timestamp,
            "lastUpdateTimestamp": timestamp,
            "info": info,
        }
        if trigger_type == "takeprofit":
            entry["takeProfitPrice"] = str(trigger_value)
        elif trigger_type == "stoploss":
            entry["stopLossPrice"] = str(trigger_value)
            entry["triggerPrice"] = str(trigger_value)
        if trigger_type:
            self.triggers[order_id] = entry
        else:
            self.live[order_id] = entry
        return public(entry)

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        params = params or {}
        self.calls.append(("fetch_open_orders", (symbol, params)))
        source = self.triggers if params.get("trigger") else self.live
        return [
            public(entry)
            for entry in source.values()
            if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_canceled_and_closed_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_canceled_and_closed_orders", (symbol, params)))
        if self.history_lag:
            return []
        return [
            public(entry) for entry in self.done if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", (symbol, since, limit, params)))
        return [dict(trade) for trade in self.trades]

    async def cancel_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        params = params or {}
        self.calls.append(("cancel_order", (order_id, symbol, params)))
        source = self.triggers if params.get("trigger") else self.live
        entry = source.pop(order_id, None)
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        info = dict(entry["info"])
        info["order_status"] = "cancelled"
        info["cancel_reason"] = "user_request"
        entry["info"] = info
        entry["status"] = "canceled"
        self.done.append(entry)
        return public(entry)


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeDeriveExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeDeriveExchange:
        instance = FakeDeriveExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: Any) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=DERIVE_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )


async def connected(
    factory: RecordingFactory, *capabilities: Any
) -> tuple[CcxtAdapter, FakeDeriveExchange]:
    config = CcxtConfig(
        "derive",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.SANDBOX,
        account_mode="net",
        options={"subaccount_id": SUBACCOUNT_ID},
    )
    adapter = CcxtAdapter(config, profile_registry=registry(*capabilities))
    await adapter.connect()
    return adapter, factory.instances[0]


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "derive", recording)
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
    if order_type is OrderType.STOP_LIMIT:
        stop_price = Decimal("31000") if side is OrderSide.BUY else Decimal("29000")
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
        "id": None,
        "symbol": "BTC/USDT:USDT",
        "contracts": 0.5,
        "side": "long",
        "timestamp": 0,
        "info": {"instrument_name": "BTC-PERP", "amount": "0.5", "mark_price": "30000"},
    }
    entry.update(overrides)
    return entry


def protection_placements(exchange: FakeDeriveExchange) -> list[dict[str, Any]]:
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


async def test_sandbox_environment_uses_derive_sandbox(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    assert exchange.sandbox == [True]


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


async def test_limit_order_sends_label_subaccount_and_expiry(
    factory: RecordingFactory,
) -> None:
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
    assert params["subaccount_id"] == SUBACCOUNT_ID
    assert params["signature_expiry_sec"] > int(time.time()) + 3_000_000
    assert "triggerPrice" not in params
    assert exchange.options.get("max_fee") == "100"
    assert result.status is OrderStatus.OPEN


async def test_market_order_signs_a_worst_price_bound(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET))

    _, arguments = exchange.calls[-1]
    assert arguments[1] == "market"
    bound = Decimal(str(arguments[4]))
    assert bound == Decimal("30000") * (Decimal("1") + Decimal("0.05"))


async def test_market_sell_order_bounds_below_the_mark(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET, side=OrderSide.SELL))

    _, arguments = exchange.calls[-1]
    bound = Decimal(str(arguments[4]))
    assert bound == Decimal("30000") * (Decimal("1") - Decimal("0.05"))


async def test_stop_limit_order_sends_the_mark_trigger(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = exchange.calls[-1]
    order_type, price, params = arguments[1], arguments[4], arguments[-1]
    assert (order_type, price) == ("limit", "30000.1")
    assert params["triggerPrice"] == "31000"
    assert params["trigger_price_type"] == "mark"
    # The trigger order rests in the trigger namespace, not the book.
    assert len(exchange.triggers) == 1
    assert not exchange.live


async def test_stop_order_is_not_declared(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(UnsupportedOrderTypeError):
        await adapter.place_order(
            UnifiedOrder(
                instrument=BTC_USDT_SWAP,
                order_type=OrderType.STOP,
                side=OrderSide.BUY,
                quantity=Decimal("0.5"),
                time_in_force=TimeInForce.GTC,
                client_order_id=CLIENT_ORDER_ID,
                price=None,
                stop_price=Decimal("31000"),
            )
        )


async def test_client_id_round_trips_through_the_label_echo(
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


async def test_trigger_order_is_found_through_the_trigger_namespace(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)
    assert found is not None
    assert found.platform_order_id == placed.platform_order_id

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)
    assert cancelled.status is OrderStatus.CANCELLED
    cancel_calls = [c for c in exchange.calls if c[0] == "cancel_order"]
    assert cancel_calls[-1][1][2].get("trigger") is True


async def test_cancel_order_reads_back_the_terminal_row(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    _, arguments = exchange.calls[-1]
    assert arguments[0] == placed.platform_order_id
    assert arguments[2] == {"subaccount_id": SUBACCOUNT_ID}


async def test_cancel_read_back_survives_order_history_lag(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.history_lag = True
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)
    assert cancelled.status is OrderStatus.CANCELLED

    # The venue history listing has not indexed the cancel yet; the parsed
    # terminal result still answers the read back and the recovery lookup.
    found = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)
    assert found is not None
    assert found.status is OrderStatus.CANCELLED

    resolution = await adapter.recover_order(recovery_context(submitted_at=NOW))
    assert resolution.kind is OrderResolutionKind.FOUND
    assert resolution.result is not None
    assert resolution.result.status is OrderStatus.CANCELLED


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


def trade_entry(order_id: str, **overrides: Any) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "id": "b9608468-9ebe-478c-aedf-38fa2f754f19",
        "symbol": "BTC/USDT:USDT",
        "order": order_id,
        "side": "buy",
        "type": None,
        "amount": "0.5",
        "price": "30000",
        "timestamp": int(NOW.timestamp() * 1000),
        "fee": {"currency": "USDC", "cost": "0.015"},
        "info": {
            "trade_id": "b9608468-9ebe-478c-aedf-38fa2f754f19",
            "order_id": order_id,
            "instrument_name": "BTC-PERP",
            "direction": "buy",
            "label": VENUE_CLIENT_ID,
            "trade_price": "30000",
            "trade_amount": "0.5",
            "timestamp": int(NOW.timestamp() * 1000),
            "trade_fee": "0.015",
            "liquidity_role": "taker",
        },
    }
    entry.update(overrides)
    return entry


async def test_fetch_fills_joins_the_label_to_the_client_id(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None
    exchange.trades.append(trade_entry(placed.platform_order_id))

    fills = await adapter.fetch_fills(since=NOW)

    assert len(fills) == 1
    key = next(iter(fills))
    assert key == CLIENT_ORDER_ID


async def test_fetch_fills_joins_through_the_order_id_map(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None
    exchange.trades.append(
        trade_entry(placed.platform_order_id, info={"order_id": placed.platform_order_id})
    )

    fills = await adapter.fetch_fills(since=NOW)

    assert len(fills) == 1
    key = next(iter(fills))
    # The unlabeled trade still joins to the owning client id via the open
    # order's platform id -> client id map.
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
    assert params["trigger_price_type"] == "mark"
    assert params["reduceOnly"] is True
    assert params["subaccount_id"] == SUBACCOUNT_ID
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
    exchange.positions = [make_position(contracts=0)]
    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, stop_loss=True)

    assert not [
        entry
        for entry in (*exchange.live.values(), *exchange.triggers.values())
        if is_protection(entry)
    ]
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
# Balance stream normalization
# ---------------------------------------------------------------------------


async def test_balance_stream_snapshot_normalizes_the_subaccount_row(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    # The venue reports margin requirements as negative contributions, and the
    # parsed structure carries the pushed per currency total.
    payload = {
        "info": [
            {
                "subaccount_id": SUBACCOUNT_ID,
                "positions_initial_margin": "-10",
                "open_orders_margin": "-5",
                "collaterals": [
                    {"asset_name": "USDC", "currency": "USDC", "amount": "1000"},
                    {"currency": "DRV", "amount": "5"},
                ],
            }
        ],
        "USDC": {"free": None, "used": None, "total": 995},
        "DRV": {"free": None, "used": None, "total": 5},
        "free": {"USDC": None, "DRV": None},
        "used": {"USDC": None, "DRV": None},
        "total": {"USDC": 995, "DRV": 5},
    }

    normalized = adapter._behavior.normalize_balance_entry(payload)

    assert normalized["free"] == {"USDC": "980", "DRV": "5"}
    assert normalized["used"] == {"USDC": "15", "DRV": "0"}
    assert normalized["total"] == {"USDC": "995", "DRV": "5"}


async def test_balance_response_sums_a_wallet_wide_read_without_double_counting(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    # A whole wallet read lists every subaccount; the aggregate totals in the
    # parsed maps must not be applied to each row.
    rows = [
        {
            "subaccount_id": 9001,
            "positions_initial_margin": "-5",
            "open_orders_margin": "-2.5",
            "collaterals": [
                {"currency": "USDC", "amount": "500"},
                {"currency": "DRV", "amount": "2.5"},
            ],
        },
        {
            "subaccount_id": 9002,
            "positions_initial_margin": "-5",
            "open_orders_margin": "-2.5",
            "collaterals": [
                {"currency": "USDC", "amount": "500"},
                {"currency": "DRV", "amount": "2.5"},
            ],
        },
    ]
    payload = {
        "info": rows,
        "free": {"USDC": None, "DRV": None},
        "used": {"USDC": None, "DRV": None},
        "total": {"USDC": 1000, "DRV": 5},
    }

    normalized = adapter._behavior.normalize_balance_response(payload)

    assert normalized["free"] == {"USDC": "985.0", "DRV": "5.0"}
    assert normalized["used"] == {"USDC": "15.0", "DRV": "0"}
    assert normalized["total"] == {"USDC": "1000", "DRV": "5.0"}


async def test_balance_stream_snapshot_without_collaterals_passes_through(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    payload = {"info": [{"subaccount_id": SUBACCOUNT_ID}], "total": {"USDC": 1}}

    assert adapter._behavior.normalize_balance_entry(payload) is payload


async def test_fetch_balances_normalizes_a_non_usdc_collateral(
    factory: RecordingFactory,
) -> None:
    adapter, fake = await connected(factory)
    # CCXT leaves the non USDC free/used empty, which the shared parser rejects
    # unless the response hook rebuilds them from the raw snapshot rows.
    fake.balance_response = {
        "info": [
            {
                "subaccount_id": SUBACCOUNT_ID,
                "positions_initial_margin": "-10",
                "open_orders_margin": "-5",
                "collaterals": [
                    {"currency": "USDC", "amount": "1000"},
                    {"currency": "DRV", "amount": "5"},
                ],
            }
        ],
        "USDC": {"free": 985.0, "used": 15.0, "total": 1000.0},
        "DRV": {"free": None, "used": None, "total": 5.0},
        "free": {"USDC": 985.0, "DRV": None},
        "used": {"USDC": 15.0, "DRV": None},
        "total": {"USDC": 1000.0, "DRV": 5.0},
    }

    balances = await adapter.fetch_balances()

    assert set(balances) == {"USDC", "DRV"}
    assert (balances["USDC"].free, balances["USDC"].used, balances["USDC"].total) == (
        Decimal("985"),
        Decimal("15"),
        Decimal("1000"),
    )
    assert (balances["DRV"].free, balances["DRV"].used, balances["DRV"].total) == (
        Decimal("5"),
        Decimal("0"),
        Decimal("5"),
    )


# ---------------------------------------------------------------------------
# Codec helpers
# ---------------------------------------------------------------------------


def test_derive_client_id_codec_round_trips() -> None:
    venue = to_derive_client_order_id(CLIENT_ORDER_ID)
    assert len(venue) == 32
    assert venue == venue.lower()
    assert from_derive_client_order_id(venue) == CLIENT_ORDER_ID
    assert from_derive_client_order_id("ute0123456789abcdef0s01234567") == (
        "ute0123456789abcdef0s01234567"
    )
