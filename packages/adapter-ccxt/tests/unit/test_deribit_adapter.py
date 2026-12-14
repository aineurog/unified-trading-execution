"""Deribit linear swap adapter wiring against a scripted testnet venue.

The fake reproduces the shape the adapter depends on: regular and trigger
orders share one listing scoped by instrument or settlement currency, the
client id echoes as the raw ``label`` field (the unified ``clientOrderId``
is always ``None``), trigger orders rest as ``order_state="untriggered"``
with ``info.order_type``/``info.trigger_price`` authoritative, positions
report no id or open time and carry ``direction``/``size_currency``/``delta``
in ``info``, protection is owned reduce only ``stop_market``/``take_market``
legs carrying deterministic ``ute<hash>`` labels, and balances arrive as
per currency account summaries.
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
    from_deribit_client_order_id,
    to_deribit_client_order_id,
)
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.ccxt.protection import deribit_protection_prefix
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
VENUE_CLIENT_ID = to_deribit_client_order_id(CLIENT_ORDER_ID)
NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
OPENED_MS = 1_796_500_000_000
INSTRUMENT_NAME = "BTC_USDC-PERPETUAL"
SYMBOL = "BTC/USDC:USDC"
# The synthesized leg id is ``<symbol>:<side>`` — one way mode keeps one row
# per instrument and a direction flip yields a new identity.
POSITION_ID = f"{SYMBOL}:long"

BTC_USDC_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDC",
    asset_class=AssetClass.FUTURES,
    currency="USDC",
    multiplier=Decimal("0.0001"),
    platform_symbol=SYMBOL,
)

DERIBIT_KEY = ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)

DERIBIT_MARKET: dict[str, Any] = {
    "id": INSTRUMENT_NAME,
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
    "contractSize": 0.0001,
    "linear": True,
    "inverse": False,
    "expiry": None,
    "precision": {"amount": 0.0001, "price": 0.1},
    "limits": {"amount": {"min": 0.0001, "max": None}, "price": {"min": None, "max": None}},
}

_TRIGGER_TYPES = frozenset(
    {"stop_market", "stop_limit", "take_market", "take_limit", "trailing_stop"}
)


def public(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in entry.items() if not key.startswith("_")}


def is_protection(entry: Mapping[str, Any]) -> bool:
    info = entry.get("info")
    label = info.get("label") if isinstance(info, Mapping) else None
    return isinstance(label, str) and label.startswith(deribit_protection_prefix(POSITION_ID))


def _unified_from_raw(row: Mapping[str, Any]) -> dict[str, Any]:
    """Convert one raw venue order row into the unified shape ccxt emits."""
    order_type = row.get("order_type")
    unified_type = "limit" if order_type in ("limit", "stop_limit", "take_limit") else "market"
    return {
        "id": row.get("order_id"),
        "clientOrderId": None,
        "status": "open",
        "symbol": SYMBOL,
        "type": unified_type,
        "side": row.get("direction"),
        "price": (
            row.get("price")
            if row.get("order_type") in ("limit", "stop_limit", "take_limit")
            else None
        ),
        "triggerPrice": None,
        "amount": row.get("amount"),
        "filled": row.get("filled_amount"),
        "remaining": None,
        "timestamp": row.get("creation_timestamp"),
        "lastTradeTimestamp": None,
        "timeInForce": "GTC",
        "postOnly": False,
        "reduceOnly": bool(row.get("reduce_only")),
        "info": dict(row),
    }


class FakeDeribitExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.markets = {SYMBOL: dict(DERIBIT_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.sandbox: list[bool] = []
        self.live: dict[str, dict[str, Any]] = {}
        self.done: list[dict[str, Any]] = []
        self.trigger_history: list[dict[str, Any]] = []
        self.hidden: set[str] = set()
        self.hide_cancelled_triggers = False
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

    def parse_orders(
        self,
        orders: Any = None,
        market: Any = None,
        since: Any = None,
        limit: Any = None,
        params: Any = None,
    ) -> Any:
        rows = orders if isinstance(orders, list) else []
        parsed = []
        for row in rows:
            if isinstance(row, Mapping) and "info" in row:
                parsed.append(dict(row))
            elif isinstance(row, Mapping):
                parsed.append(_unified_from_raw(row))
        return parsed

    async def fetch_balance(self) -> Any:
        self.calls.append(("fetch_balance", None))
        summary = {
            "currency": "USDC",
            "equity": 1000.0,
            "available_funds": 1000.0,
            "initial_margin": 0.0,
            "open_orders_margin": 0.0,
            "locked_balance": 0.0,
            "maintenance_margin": 0.0,
            "margin_model": "segregated_sm",
        }
        return {
            "free": {"USDC": 1000.0},
            "used": {"USDC": 0.0},
            "total": {"USDC": 1000.0},
            "info": {"summaries": [summary]},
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
        order_id = f"USDC-21004925{self._sequence:010d}"
        timestamp = int(datetime.now(UTC).timestamp() * 1000)

        leg_price = params.get("stopLossPrice") or params.get("takeProfitPrice")
        if leg_price is not None:
            venue_type = "stop_market" if params.get("stopLossPrice") is not None else "take_market"
            if price is not None:
                venue_type += "_limit" if venue_type.endswith("market") else ""
            trigger_price = leg_price
        elif params.get("triggerPrice") is not None:
            venue_type = "stop_limit" if price is not None else "stop_market"
            trigger_price = params["triggerPrice"]
        else:
            venue_type = "limit" if order_type == "limit" else "market"
            trigger_price = None

        raw = {
            "label": params.get("label") or "",
            "price": price if price is not None else 0.0,
            "user_id": 376000,
            "direction": str(side),
            "time_in_force": "good_til_cancelled",
            "instrument_name": INSTRUMENT_NAME,
            "amount": float(amount),
            "web": False,
            "api": True,
            "order_id": order_id,
            "creation_timestamp": timestamp,
            "mmp": False,
            "post_only": False,
            "replaced": False,
            "filled_amount": 0.0,
            "average_price": 0.0,
            "reduce_only": bool(params.get("reduceOnly")),
            "last_update_timestamp": timestamp,
            "contracts": float(amount) / 0.0001,
            "is_liquidation": False,
            "order_state": "untriggered" if trigger_price is not None else "open",
            "order_type": venue_type,
            "risk_reducing": False,
            "trigger_price": trigger_price,
            "trigger": params.get("trigger") or "last_price",
        }
        entry = _unified_from_raw(raw)
        entry["status"] = "open"
        entry["info"] = raw
        self.live[order_id] = entry
        return public(entry)

    async def fetch_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_order", (order_id, symbol)))
        if order_id in self.hidden:
            raise ccxt_errors.OrderNotFound(str(order_id))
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

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", (symbol, since, limit)))
        return [
            dict(trade) for trade in self.trades if symbol is None or trade.get("symbol") == symbol
        ]

    async def cancel_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("cancel_order", (order_id, symbol, params)))
        entry = self.live.pop(order_id, None)
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        info = dict(entry["info"])
        was_trigger = info.get("order_type") in _TRIGGER_TYPES or (
            info.get("order_state") == "untriggered"
        )
        created = info.get("creation_timestamp")
        info["order_state"] = "cancelled"
        info["cancel_reason"] = "user_request"
        entry["info"] = info
        entry["status"] = "canceled"
        self.done.append(entry)
        if was_trigger:
            timestamp = int(datetime.now(UTC).timestamp() * 1000)
            self.trigger_history.append(
                {
                    "trigger_order_id": order_id,
                    "order_state": "cancelled",
                    "timestamp": timestamp,
                    "last_update_timestamp": created or timestamp,
                }
            )
            if self.hide_cancelled_triggers:
                self.hidden.add(order_id)
        return {"order_id": order_id}

    async def watch_balance(self) -> Any:
        return {}

    async def watch_orders(self) -> Any:
        return []

    async def watch_my_trades(self) -> Any:
        return []

    async def private_get_get_open_orders_by_currency(self, params: Any = None) -> Any:
        self.calls.append(("private_get_get_open_orders_by_currency", params))
        return {"jsonrpc": "2.0", "result": [entry["info"] for entry in self.live.values()]}

    async def private_get_get_order_history_by_currency(self, params: Any = None) -> Any:
        self.calls.append(("private_get_get_order_history_by_currency", params))
        rows = [entry["info"] for entry in self.done if entry.get("id") not in self.hidden]
        return {"jsonrpc": "2.0", "result": rows}

    async def private_get_get_order_history_by_instrument(self, params: Any = None) -> Any:
        self.calls.append(("private_get_get_order_history_by_instrument", params))
        rows = [entry["info"] for entry in self.done if entry.get("id") not in self.hidden]
        return {"jsonrpc": "2.0", "result": rows}

    async def private_get_get_trigger_order_history(self, params: Any = None) -> Any:
        self.calls.append(("private_get_get_trigger_order_history", params))
        return {"jsonrpc": "2.0", "result": {"entries": list(self.trigger_history)}}

    async def private_get_get_order_state(self, params: Any = None) -> Any:
        self.calls.append(("private_get_get_order_state", params))
        order_id = (params or {}).get("order_id")
        for entry in (*self.live.values(), *self.done):
            if entry.get("id") == order_id:
                return {"jsonrpc": "2.0", "result": entry["info"]}
        return {"jsonrpc": "2.0", "error": {"message": "order not found"}}


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeDeribitExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeDeribitExchange:
        instance = FakeDeribitExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: Any) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=DERIBIT_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )


async def connected(
    factory: RecordingFactory, *capabilities: Any
) -> tuple[CcxtAdapter, FakeDeribitExchange]:
    config = CcxtConfig(
        "deribit",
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
    monkeypatch.setattr(ccxt_async, "deribit", recording)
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
        instrument=BTC_USDC_SWAP,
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
        "size": 15000.0,
        "kind": "future",
        "user_id": 376000,
        "maintenance_margin": 0.0,
        "initial_margin": 0.0,
        "open_orders_margin": 0.0,
        "direction": "buy",
        "index_price": 30000.0,
        "instrument_name": INSTRUMENT_NAME,
        "settlement_price": 30000.0,
        "mark_price": 30000.0,
        "leverage": 50,
        "delta": 0.5,
        "average_price": 30000.0,
        "floating_profit_loss": 0.0,
        "realized_profit_loss": 0.0,
        "size_currency": 0.5,
        "estimated_liquidation_price": None,
    }
    entry: dict[str, Any] = {
        "id": None,
        "symbol": SYMBOL,
        "timestamp": None,
        "datetime": None,
        "lastUpdateTimestamp": OPENED_MS,
        "contracts": 0.5,
        "side": "long",
        "entryPrice": 30000.0,
        "notional": 15000.0,
        "liquidationPrice": None,
        "leverage": 50,
        "marginMode": None,
        "initialMargin": None,
        "maintenanceMargin": None,
        "unrealizedPnl": 0.0,
        "realizedPnl": 0.0,
        "percentage": None,
        "info": info,
    }
    for key, value in overrides.items():
        if key in info:
            info[key] = value
        else:
            entry[key] = value
    return entry


def protection_placements(exchange: FakeDeribitExchange) -> list[dict[str, Any]]:
    placements = []
    for name, arguments in exchange.calls:
        if name != "create_order" or not isinstance(arguments, tuple) or len(arguments) != 6:
            continue
        params = arguments[-1]
        if isinstance(params, Mapping) and (
            isinstance(params.get("label"), str) and params["label"].startswith("ute")
        ):
            placements.append(dict(params))
    return placements


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------


async def test_sandbox_environment_uses_set_sandbox_mode(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    assert exchange.sandbox == [True]


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


async def test_limit_order_sends_the_label_client_id(factory: RecordingFactory) -> None:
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
    assert params["label"] == VENUE_CLIENT_ID
    assert "stopLossPrice" not in params
    assert result.status is OrderStatus.OPEN


async def test_market_order_omits_the_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.MARKET))

    _, arguments = exchange.calls[-1]
    assert arguments[1] == "market"
    assert arguments[4] is None


async def test_stop_order_sends_the_stop_loss_alias(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP))

    _, arguments = exchange.calls[-1]
    order_type, price, params = arguments[1], arguments[4], arguments[-1]
    assert (order_type, price) == ("market", None)
    assert params["stopLossPrice"] == "31000"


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


async def test_cancel_order_reads_back_through_fetch_order(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    placed = await adapter.place_order(make_order(OrderType.LIMIT))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    assert ("cancel_order", (placed.platform_order_id, SYMBOL, {})) in exchange.calls


async def test_cancel_trigger_resolves_through_trigger_history(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.hide_cancelled_triggers = True
    placed = await adapter.place_order(make_order(OrderType.STOP))
    assert placed.platform_order_id is not None

    cancelled = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert cancelled.status is OrderStatus.CANCELLED
    assert cancelled.platform_order_id == placed.platform_order_id
    assert ("cancel_order", (placed.platform_order_id, SYMBOL, {})) in exchange.calls
    assert any(name == "private_get_get_trigger_order_history" for name, _ in exchange.calls)


async def test_repeat_cancel_of_cancelled_trigger_is_idempotent(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.hide_cancelled_triggers = True
    placed = await adapter.place_order(make_order(OrderType.STOP))
    assert placed.platform_order_id is not None

    first = await adapter.cancel_order(CLIENT_ORDER_ID)
    second = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert first.status is OrderStatus.CANCELLED
    assert second.status is OrderStatus.CANCELLED
    venue_cancels = [arguments for name, arguments in exchange.calls if name == "cancel_order"]
    assert venue_cancels == [(placed.platform_order_id, SYMBOL, {})]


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
        "id": "USDC-58086515",
        "info": {
            "timestamp": FILL_MS,
            "state": "filled",
            "price": 30000.0,
            "user_id": 376000,
            "direction": "buy",
            "instrument_name": INSTRUMENT_NAME,
            "trade_seq": 15804591,
            "amount": 0.5,
            "api": True,
            "mark_price": 30000.0,
            "order_id": order_id,
            "matching_id": None,
            "profit_loss": 0.0,
            "reduce_only": False,
            "trade_id": "USDC-58086515",
            "self_trade": False,
            "fee": 7.5,
            "fee_currency": "USDC",
            "order_type": "market",
            "liquidity": "T",
        },
        "timestamp": FILL_MS,
        "datetime": "2026-12-10T12:00:00.000Z",
        "symbol": SYMBOL,
        "order": order_id,
        "type": "market",
        "side": "buy",
        "takerOrMaker": "taker",
        "price": 30000.0,
        "amount": 0.5,
        "cost": 15000.0,
        "fee": {"cost": 7.5, "currency": "USDC"},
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


# ---------------------------------------------------------------------------
# Balance normalization
# ---------------------------------------------------------------------------


async def test_fetch_balance_rebuilds_margin_basis_maps(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    balances = await adapter.fetch_balances()

    usdc = balances.get("USDC")
    assert usdc is not None
    assert Decimal(str(usdc.free)) == Decimal("1000")
    assert Decimal(str(usdc.used)) == Decimal("0")
    assert Decimal(str(usdc.total)) == Decimal("1000")


async def test_balance_stream_entry_emits_only_the_pushed_currency(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    entry = {
        "free": {"USDC": 1000.0},
        "used": {"USDC": 0.0},
        "total": {"USDC": 1000.0},
        "info": {
            "currency": "USDC",
            "available_funds": "900",
            "initial_margin": "20",
            "open_orders_margin": "5",
            "locked_balance": "5",
        },
    }

    normalized = adapter._behavior.normalize_balance_entry(entry)

    assert normalized == {
        "free": {"USDC": "900"},
        "used": {"USDC": "30"},
        "total": {"USDC": "930"},
    }


async def test_balance_stream_entry_without_currency_is_empty(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)

    normalized = adapter._behavior.normalize_balance_entry(
        {"info": {"currency": "", "available_funds": "900"}}
    )

    assert normalized == {"free": {}, "used": {}, "total": {}}


async def test_stream_channels_omit_positions(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    assert adapter._behavior.supports_position_stream() is False
    names = [channel.name for channel in adapter._stream_channels(exchange)]
    assert names == ["balance", "orders", "fills"]


async def test_prepare_markets_clears_only_swap_expiry(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.markets[SYMBOL]["expiry"] = 253402300799000
    exchange.markets["BTC_USDC-20261231"] = {
        "type": "future",
        "expiry": 1798675200000,
    }

    adapter._behavior.prepare_markets(exchange)

    assert exchange.markets[SYMBOL]["expiry"] is None
    assert exchange.markets["BTC_USDC-20261231"]["expiry"] == 1798675200000


async def test_short_position_with_signed_size_currency_is_kept(
    factory: RecordingFactory,
) -> None:
    """A row with direction sell reports ``size_currency`` signed; the
    magnitude must still produce a leg or every short position reads as flat."""
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position(direction="sell", size_currency=-0.5, delta=-0.5)]

    positions = await adapter.fetch_positions()

    assert len(positions) == 1
    position = positions[0]
    assert position.position_id == f"{SYMBOL}:short"
    assert position.quantity < 0


# ---------------------------------------------------------------------------
# Position protection
# ---------------------------------------------------------------------------


async def test_protection_places_owned_reduce_only_trigger_legs(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDC_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    placements = protection_placements(exchange)
    assert len(placements) == 1
    params = placements[0]
    assert params["stopLossPrice"] == "28000"
    assert params["reduceOnly"] is True
    assert params["label"].startswith("ute")

    read = await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is None
    assert read[1] is not None and read[1].trigger_price == Decimal("28000")
    assert await adapter.fetch_open_orders() == {}


async def test_protection_reprice_replaces_the_leg(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDC_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    await adapter.modify_position_tpsl(
        BTC_USDC_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("27000")),
    )

    placements = protection_placements(exchange)
    assert len(placements) == 2
    assert placements[0]["label"] != placements[1]["label"]
    read = await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID)
    assert read is not None
    assert read[1] is not None and read[1].trigger_price == Decimal("27000")


async def test_clear_protection_side_keeps_the_other(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDC_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    await adapter.clear_position_tpsl(BTC_USDC_SWAP, POSITION_ID, stop_loss=True)

    read = await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("35000")
    assert read[1] is None


async def test_clear_protection_on_flat_position_cancels_everything(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDC_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    exchange.positions = [make_position(direction="zero", size_currency=0.0, delta=0.0)]
    await adapter.clear_position_tpsl(BTC_USDC_SWAP, POSITION_ID, stop_loss=True)

    assert not [entry for entry in exchange.live.values() if is_protection(entry)]
    assert await adapter.get_position_tpsl(BTC_USDC_SWAP, POSITION_ID) is None


async def test_missing_position_raises_not_found(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(OrderNotFoundError):
        await adapter.modify_position_tpsl(
            BTC_USDC_SWAP,
            POSITION_ID,
            stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
        )


# ---------------------------------------------------------------------------
# Codec helpers
# ---------------------------------------------------------------------------


def test_deribit_client_id_codec_round_trips() -> None:
    venue = to_deribit_client_order_id(CLIENT_ORDER_ID)
    assert len(venue) == 32
    assert from_deribit_client_order_id(venue) == CLIENT_ORDER_ID
    assert from_deribit_client_order_id("ute0123456789abcdef0t01234567") == (
        "ute0123456789abcdef0t01234567"
    )
