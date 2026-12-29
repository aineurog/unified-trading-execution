"""Nado linear swap adapter wiring against a scripted testnet venue.

The fake reproduces the shape the adapter depends on, all verified on the
Ink Sepolia testnet: limit only orders whose only client supplied value is
the integer ``id`` request id echoed on open rows (``info.id`` regular
space, ``info.order.id`` trigger space) and absent from archive rows; two
order spaces — book orders under ``fetch_open_orders`` per product and
trigger service orders under ``fetch_orders(params={"trigger": True})``
which ``fetch_order`` cannot read by digest; the appendix bitfield
carrying time in force, reduce only, and the trigger flag; x18 fixed
point raw fields; sparse ``order_update`` stream pushes; and positions
with no venue id, so identity is ``<symbol>:<side>``.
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
from unified_trading_execution.ccxt.orders import (
    from_nado_client_order_id,
    is_same_client_order_id,
    to_nado_client_order_id,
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
VENUE_REQUEST_ID = int(to_nado_client_order_id(CLIENT_ORDER_ID))
NOW = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
SYMBOL = "BTC/USDT0:USDT0"
PRODUCT_ID = 2
POSITION_ID = f"{SYMBOL}:long"
_X18 = Decimal(10) ** 18

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT0",
    asset_class=AssetClass.FUTURES,
    currency="USDT0",
    multiplier=Decimal("1"),
    platform_symbol=SYMBOL,
)

NADO_KEY = ExchangeProfileKey("nado", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)

NADO_MARKET: dict[str, Any] = {
    "id": str(PRODUCT_ID),
    "symbol": SYMBOL,
    "base": "BTC",
    "quote": "USDT0",
    "settle": "USDT0",
    "settleId": "USDT0",
    "baseId": "BTC",
    "quoteId": "USDT0",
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

_TIF_APPENDIX = {"GTC": 0, "IOC": 1, "FOK": 2}
_TRIGGER_CONDITION = {
    "stopLossPrice": {"buy": "oracle_price_above", "sell": "oracle_price_below"},
    "takeProfitPrice": {"buy": "oracle_price_below", "sell": "oracle_price_above"},
}


def _x18(value: object) -> str:
    """Render a decimal as the venue's signed x18 fixed point string."""
    return str(int(Decimal(str(value)) * _X18))


def _appendix(*, tif: str = "GTC", reduce_only: bool = False, trigger: bool = False) -> str:
    value = 1 + _TIF_APPENDIX.get(tif, 0) * 512
    if reduce_only:
        value += 2048
    if trigger:
        value += 4096
    return str(value)


def _signed_amount(side: str, amount: object) -> str:
    value = Decimal(str(amount))
    return _x18(-value if side == "sell" else value)


def _unified_regular(entry_info: Mapping[str, Any], **overrides: Any) -> dict[str, Any]:
    """Build the unified book order row ccxt emits for a regular order."""
    price = Decimal(str(entry_info["price_x18"])) / _X18
    amount = abs(Decimal(str(entry_info["amount"]))) / _X18
    appendix = int(str(entry_info["appendix"]))
    tif_bits = (appendix >> 9) & 3
    unified: dict[str, Any] = {
        "id": entry_info["digest"],
        "clientOrderId": None,
        "symbol": SYMBOL,
        "type": "limit",
        "timeInForce": {0: "GTC", 1: "IOC", 2: "FOK", 3: "PO"}[tif_bits],
        "postOnly": tif_bits == 3,
        "side": "sell" if Decimal(str(entry_info["amount"])) < 0 else "buy",
        "price": float(price),
        "stopPrice": None,
        "triggerPrice": None,
        "amount": float(amount),
        "cost": 0.0,
        "average": None,
        "filled": 0.0,
        "remaining": float(amount),
        "status": "open",
        "fee": None,
        "trades": [],
        "fees": [],
        "reduceOnly": bool(appendix & 2048) or None,
        "takeProfitPrice": None,
        "stopLossPrice": None,
        "timestamp": int(entry_info["placed_at"]) * 1000,
        "lastTradeTimestamp": None,
        "lastUpdateTimestamp": None,
        "info": dict(entry_info),
    }
    unified.update(overrides)
    return unified


def _unified_trigger(raw: Mapping[str, Any], **overrides: Any) -> dict[str, Any]:
    """Build the unified trigger service row ccxt emits."""
    order = raw["order"]
    inner = order["order"]
    trigger = order.get("trigger") or {}
    requirement = ((trigger.get("price_trigger") or {}).get("price_requirement")) or {}
    status_raw = raw.get("status")
    if isinstance(status_raw, Mapping):
        status = "canceled" if "cancelled" in status_raw else "closed"
    else:
        status = "open"
    price = Decimal(str(inner["priceX18"])) / _X18
    amount = abs(Decimal(str(inner["amount"]))) / _X18
    trigger_price = None
    for key in ("oracle_price_above", "oracle_price_below"):
        if requirement.get(key):
            trigger_price = Decimal(str(requirement[key])) / _X18
    unified: dict[str, Any] = {
        "id": inner["digest"],
        "clientOrderId": None,
        "symbol": SYMBOL,
        "type": "limit",
        "timeInForce": None,
        "postOnly": None,
        "side": "sell" if Decimal(str(inner["amount"])) < 0 else "buy",
        "price": float(price),
        "stopPrice": None,
        "triggerPrice": float(trigger_price) if trigger_price is not None else None,
        "amount": float(amount),
        "cost": None,
        "average": None,
        "filled": None,
        "remaining": None,
        "status": status,
        "fee": None,
        "trades": [],
        "fees": [],
        "reduceOnly": None,
        "takeProfitPrice": None,
        "stopLossPrice": None,
        "timestamp": int(raw["placed_at"]) * 1000,
        "lastTradeTimestamp": None,
        "lastUpdateTimestamp": int(raw["updated_at"]) * 1000,
        "info": {
            "order": dict(order),
            "status": status_raw,
            "placed_at": raw["placed_at"],
            "updated_at": raw["updated_at"],
        },
    }
    unified.update(overrides)
    return unified


def _trigger_condition(params: Mapping[str, Any], side: str) -> tuple[str, str] | None:
    """Return ``(requirement key, trigger price)`` for a trigger create."""
    if params.get("triggerPrice") is not None:
        direction = params.get("triggerDirection")
        key = "oracle_price_above" if direction == "ascending" else "oracle_price_below"
        return key, str(params["triggerPrice"])
    for param, directions in _TRIGGER_CONDITION.items():
        if params.get(param) is not None:
            return directions[side], str(params[param])
    return None


class FakeNadoExchange:
    rateLimit = 1000
    precisionMode = 4

    def __init__(self, parameters: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.options = dict(parameters.get("options", {}))
        self.markets = {SYMBOL: dict(NADO_MARKET)}
        self.calls: list[tuple[str, Any]] = []
        self.sandbox: list[bool] = []
        self.regular: dict[str, dict[str, Any]] = {}
        self.triggers: dict[str, dict[str, Any]] = {}
        self.closed: list[dict[str, Any]] = []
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
            "free": {"USDT0": 1000.0},
            "used": {},
            "total": {"USDT0": 1000.0},
            "info": {},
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
        digest = f"0x{self._sequence:064x}"
        request_id = params.get("id")
        condition = _trigger_condition(params, str(side))
        placed_at = int(datetime.now(UTC).timestamp())
        if condition is not None:
            key, trigger_value = condition
            tif = str(params.get("timeInForce") or "GTC")
            inner: dict[str, Any] = {
                "sender": "0x" + "00" * 20,
                "priceX18": _x18(price),
                "amount": _signed_amount(str(side), amount),
                "expiration": "4294967295",
                "nonce": str(1_000_000 + self._sequence),
                "appendix": _appendix(
                    tif=tif,
                    reduce_only=bool(params.get("reduceOnly")),
                    trigger=True,
                ),
                "digest": digest,
            }
            raw: dict[str, Any] = {
                "order": {
                    "order": inner,
                    "signature": "0x" + "11" * 65,
                    "product_id": PRODUCT_ID,
                    "spot_leverage": None,
                    "borrow_margin": None,
                    "trigger": {
                        "price_trigger": {
                            "price_requirement": {key: _x18(trigger_value)},
                            "dependency": None,
                        }
                    },
                    "digest": digest,
                    "id": request_id,
                    "routing_mode": "clob_only",
                },
                "status": "waiting_price",
                "placed_at": placed_at,
                "updated_at": placed_at,
            }
            entry = _unified_trigger(raw)
            entry["info"] = {
                "place_order": {
                    "product_id": PRODUCT_ID,
                    "id": request_id,
                    "trigger": raw["order"]["trigger"],
                },
                "status": "success",
                "data": {"digest": digest},
                "request_type": "execute_place_order",
            }
            listing = _unified_trigger(raw)
            listing["info"] = {
                "order": dict(raw["order"]),
                "status": raw["status"],
                "placed_at": raw["placed_at"],
                "updated_at": raw["updated_at"],
            }
            self.triggers[digest] = {"raw": raw, "entry": listing}
            return dict(entry)

        tif = str(params.get("timeInForce") or "GTC")
        info: dict[str, Any] = {
            "product_id": PRODUCT_ID,
            "sender": "0x" + "00" * 20,
            "price_x18": _x18(price),
            "amount": _signed_amount(str(side), amount),
            "expiration": "4294967295",
            "order_type": "default",
            "nonce": str(1_000_000 + self._sequence),
            "appendix": _appendix(tif=tif, reduce_only=bool(params.get("reduceOnly"))),
            "unfilled_amount": _signed_amount(str(side), amount),
            "digest": digest,
            "placed_at": placed_at,
            "id": request_id,
        }
        entry = _unified_regular(info)
        entry["info"] = {
            "place_order": {"product_id": PRODUCT_ID, "id": request_id, "order": info},
            "status": "success",
            "data": {"digest": digest},
            "request_type": "execute_place_order",
        }
        self.regular[digest] = entry
        return dict(entry)

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_open_orders", (symbol, since, limit, params)))
        return [
            dict(entry)
            for entry in self.regular.values()
            if symbol is None or entry.get("symbol") == symbol
        ]

    async def fetch_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_orders", (symbol, since, limit, params)))
        if not (params or {}).get("trigger"):
            raise ccxt_errors.NotSupported("nado fetchOrders only support trigger")
        return [
            dict(record["entry"])
            for record in self.triggers.values()
            if symbol is None or record["entry"].get("symbol") == symbol
        ]

    async def fetch_order(self, order_id: Any, symbol: Any = None, params: Any = None) -> Any:
        self.calls.append(("fetch_order", (order_id, symbol, params)))
        entry = self.regular.get(str(order_id))
        if entry is None:
            for closed in self.closed:
                if closed.get("id") == str(order_id):
                    entry = closed
                    break
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        return dict(entry)

    async def fetch_closed_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_closed_orders", (symbol, since, limit, params)))
        return [
            dict(entry) for entry in self.closed if symbol is None or entry.get("symbol") == symbol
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
        if params.get("trigger"):
            record = self.triggers.get(str(order_id))
            if record is None:
                raise ccxt_errors.OrderNotFound(str(order_id))
            raw = record["raw"]
            raw["status"] = {"cancelled": "user_requested"}
            raw["updated_at"] = int(datetime.now(UTC).timestamp())
            record["entry"] = _unified_trigger(raw)
            record["entry"]["info"] = {
                "order": dict(raw["order"]),
                "status": raw["status"],
                "placed_at": raw["placed_at"],
                "updated_at": raw["updated_at"],
            }
            return None
        entry = self.regular.get(str(order_id))
        if entry is None:
            raise ccxt_errors.OrderNotFound(str(order_id))
        entry["status"] = "canceled"
        self.closed.append(dict(entry))
        del self.regular[str(order_id)]
        return dict(entry)


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[FakeNadoExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeNadoExchange:
        instance = FakeNadoExchange(parameters)
        self.instances.append(instance)
        return instance


def registry(*capabilities: Any) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=NADO_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )


async def connected(
    factory: RecordingFactory, *capabilities: Any
) -> tuple[CcxtAdapter, FakeNadoExchange]:
    config = CcxtConfig(
        "nado",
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
    monkeypatch.setattr(ccxt_async, "nado", recording)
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
        "datetime": "2026-12-28T12:00:00.000Z",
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
        "info": {"product_id": PRODUCT_ID},
    }
    entry.update(overrides)
    return entry


def _request_id(entry: Mapping[str, Any]) -> int | None:
    """Return the echoed request id on a regular or trigger order row."""
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return None
    raw = info.get("id")
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    place = info.get("order")
    if isinstance(place, Mapping):
        raw = place.get("id")
        if isinstance(raw, int) and not isinstance(raw, bool):
            return raw
    return None


def is_protection(entry: Mapping[str, Any]) -> bool:
    request_id = _request_id(entry)
    return request_id is not None and request_id >= 2**52


def open_protection(exchange: FakeNadoExchange) -> list[dict[str, Any]]:
    """Return every resting protective order across both spaces."""
    rows = list(exchange.regular.values())
    rows.extend(record["entry"] for record in exchange.triggers.values())
    return [entry for entry in rows if entry.get("status") == "open" and is_protection(entry)]


def protection_placements(exchange: FakeNadoExchange) -> list[dict[str, Any]]:
    placements = []
    for name, arguments in exchange.calls:
        if name != "create_order" or not isinstance(arguments, tuple) or len(arguments) != 6:
            continue
        params = arguments[-1]
        if not isinstance(params, Mapping):
            continue
        request_id = params.get("id")
        if isinstance(request_id, int) and request_id >= 2**52:
            placements.append(dict(params))
    return placements


# ---------------------------------------------------------------------------
# Connection and codec
# ---------------------------------------------------------------------------


async def test_sandbox_environment_uses_set_sandbox_mode(factory: RecordingFactory) -> None:
    _, exchange = await connected(factory)

    assert exchange.sandbox == [True]


async def test_client_parameters_map_the_key_pair_to_wallet_credentials() -> None:
    parameters: dict[str, Any] = {"apiKey": "0xprivate", "secret": "0xwallet", "options": {}}
    adapter = CcxtAdapter(
        CcxtConfig(
            "nado",
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
            environment=CcxtEnvironment.SANDBOX,
            account_mode="net",
        ),
        profile_registry=registry(),
    )
    adapter._behavior.client_parameters(parameters)

    assert parameters["privateKey"] == "0xprivate"
    assert parameters["walletAddress"] == "0xwallet"
    assert "apiKey" not in parameters
    assert "secret" not in parameters
    assert parameters["options"]["builderFee"] is False


def test_client_order_id_codec() -> None:
    venue_id = to_nado_client_order_id(CLIENT_ORDER_ID)
    assert venue_id.isdigit()
    assert 0 < int(venue_id) < 2**53
    assert to_nado_client_order_id(venue_id) == venue_id
    assert from_nado_client_order_id(venue_id) == venue_id

    leg = "ute" + "a" * 40
    flagged = int(to_nado_client_order_id(leg))
    assert flagged >= 2**52

    with pytest.raises(InvalidOrderError):
        to_nado_client_order_id("not-a-uuid")


def test_client_order_id_comparison_uses_venue_space() -> None:
    assert is_same_client_order_id(
        to_nado_client_order_id(CLIENT_ORDER_ID), CLIENT_ORDER_ID, exchange_id="nado"
    )
    assert not is_same_client_order_id("12345", CLIENT_ORDER_ID, exchange_id="nado")


# ---------------------------------------------------------------------------
# Placement
# ---------------------------------------------------------------------------


async def test_limit_order_sends_the_request_id(factory: RecordingFactory) -> None:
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
    assert params["id"] == VENUE_REQUEST_ID
    assert "triggerPrice" not in params
    assert result.status is OrderStatus.OPEN
    assert result.platform_order_id is not None


async def test_market_order_is_an_ioc_limit_at_the_price_bound(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    result = await adapter.place_order(make_order(OrderType.MARKET))

    _, arguments = exchange.calls[-1]
    _, order_type, _, _amount, price, params = arguments
    assert order_type == "limit"
    assert Decimal(str(price)) == Decimal("33000")
    assert params["timeInForce"] == "IOC"
    assert result.status is OrderStatus.OPEN


async def test_stop_buy_sends_trigger_price_and_ascending_direction(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP))

    _, arguments = exchange.calls[-1]
    _, order_type, side, _, _price, params = arguments
    assert order_type == "limit"
    assert side == "buy"
    assert params["triggerPrice"] == "31000"
    assert params["triggerDirection"] == "ascending"
    assert len(exchange.triggers) == 1


async def test_stop_sell_sends_descending_direction(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP, side=OrderSide.SELL))

    _, arguments = exchange.calls[-1]
    _, _, side, _, _, params = arguments
    assert side == "sell"
    assert params["triggerDirection"] == "descending"


async def test_stop_limit_keeps_the_limit_price(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)

    await adapter.place_order(make_order(OrderType.STOP_LIMIT))

    _, arguments = exchange.calls[-1]
    _, _, _, _, price, params = arguments
    assert price == "30000.1"
    assert params["triggerPrice"] == "31000"


async def test_reduce_only_threads_the_param(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    order = UnifiedOrder(
        instrument=BTC_USDT_SWAP,
        order_type=OrderType.LIMIT,
        side=OrderSide.SELL,
        quantity=Decimal("0.5"),
        time_in_force=TimeInForce.GTC,
        client_order_id=CLIENT_ORDER_ID,
        price=Decimal("30000.1"),
        stop_price=None,
        reduce_only=True,
    )

    await adapter.place_order(order)

    _, arguments = exchange.calls[-1]
    assert arguments[-1]["reduceOnly"] is True


async def test_gtd_is_rejected(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(UnsupportedOrderTypeError):
        await adapter.place_order(make_order(OrderType.LIMIT, time_in_force=TimeInForce.GTD))


# ---------------------------------------------------------------------------
# Reads and cancel
# ---------------------------------------------------------------------------


async def test_open_entries_cover_book_and_trigger_spaces(
    factory: RecordingFactory,
) -> None:
    adapter, _exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))
    trigger_order = make_order(OrderType.STOP)
    trigger_order.client_order_id = "1b1b345e-2821-40e2-ad83-4ecb18a06877"
    await adapter.place_order(trigger_order)

    orders = await adapter.fetch_open_orders()

    assert len(orders) == 2
    for record in orders.values():
        assert record.client_order_id in (
            CLIENT_ORDER_ID,
            "1b1b345e-2821-40e2-ad83-4ecb18a06877",
        )


async def test_cancel_regular_order_reads_back_canceled(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))

    result = await adapter.cancel_order(CLIENT_ORDER_ID)

    assert result.status is OrderStatus.CANCELLED
    assert exchange.regular == {}


async def test_cancel_trigger_order_polls_the_trigger_listing(
    factory: RecordingFactory,
) -> None:
    adapter, _exchange = await connected(factory)
    trigger_order = make_order(OrderType.STOP)
    trigger_order.client_order_id = "1b1b345e-2821-40e2-ad83-4ecb18a06877"
    await adapter.place_order(trigger_order)

    result = await adapter.cancel_order("1b1b345e-2821-40e2-ad83-4ecb18a06877")

    assert result.status is OrderStatus.CANCELLED


async def test_cancel_unknown_order_raises_not_found(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    with pytest.raises(OrderNotFoundError):
        await adapter.cancel_order(CLIENT_ORDER_ID)


async def test_get_order_by_client_id_finds_terminal_orders(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))
    digest = next(iter(exchange.regular))
    exchange.regular[digest]["status"] = "canceled"
    exchange.closed.append(dict(exchange.regular[digest]))
    del exchange.regular[digest]

    result = await adapter.get_order_by_client_id(CLIENT_ORDER_ID)

    assert result is not None
    assert result.status is OrderStatus.CANCELLED


async def test_recover_order_reports_absent(factory: RecordingFactory) -> None:
    adapter, _ = await connected(factory)

    resolution = await adapter.recover_order(recovery_context(submitted_at=NOW))

    assert resolution.kind is OrderResolutionKind.ABSENT


# ---------------------------------------------------------------------------
# Position protection
# ---------------------------------------------------------------------------


async def test_modify_position_tpsl_places_flagged_trigger_legs(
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
    assert params["reduceOnly"] is True
    assert params["stopLossPrice"] == "28000"
    assert params["id"] >= 2**52
    legs = open_protection(exchange)
    assert len(legs) == 1


async def test_get_position_tpsl_reads_back_both_sides(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    read = await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID)

    assert read is not None
    assert read[0] is not None and read[0].trigger_price == Decimal("35000")
    assert read[1] is not None and read[1].trigger_price == Decimal("28000")
    assert len(open_protection(exchange)) == 2


async def test_clear_position_tpsl_cancels_only_the_named_side(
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
    assert read[0] is not None and read[0].trigger_price == Decimal("35000")
    assert read[1] is None
    assert len(open_protection(exchange)) == 1


async def test_flat_position_clears_all_protection(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )
    exchange.positions = [make_position(contracts=0.0, side=None)]

    await adapter.clear_position_tpsl(BTC_USDT_SWAP, POSITION_ID, stop_loss=True)

    assert open_protection(exchange) == []
    assert await adapter.get_position_tpsl(BTC_USDT_SWAP, POSITION_ID) is None


async def test_protection_legs_stay_out_of_the_open_order_mirror(
    factory: RecordingFactory,
) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
    )

    assert await adapter.fetch_open_orders() == {}


async def test_reprice_replaces_only_the_changed_side(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    await adapter.modify_position_tpsl(
        BTC_USDT_SWAP,
        POSITION_ID,
        take_profit=TpSlAttachment(trigger_price=Decimal("35000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("28000")),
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
    assert len(open_protection(exchange)) == 2


async def test_limit_attachment_is_rejected(factory: RecordingFactory) -> None:
    adapter, exchange = await connected(factory)
    exchange.positions = [make_position()]

    with pytest.raises(ValueError):
        await adapter.modify_position_tpsl(
            BTC_USDT_SWAP,
            POSITION_ID,
            stop_loss=TpSlAttachment(trigger_price=Decimal("28000"), limit_price=Decimal("27900")),
        )


# ---------------------------------------------------------------------------
# Stream translation
# ---------------------------------------------------------------------------


async def _place_and_cache(factory: RecordingFactory) -> tuple[CcxtAdapter, FakeNadoExchange, str]:
    adapter, exchange = await connected(factory)
    await adapter.place_order(make_order(OrderType.LIMIT))
    digest = next(iter(exchange.regular))
    return adapter, exchange, digest


def _order_update(digest: str, reason: str, **fields: Any) -> dict[str, Any]:
    return {
        "id": digest,
        "symbol": SYMBOL,
        "type": "order_update",
        "timestamp": int(NOW.timestamp() * 1000),
        "datetime": "2026-12-28T12:00:00.000Z",
        "amount": fields.get("amount", "0"),
        "filled_qty": fields.get("filled_qty"),
        "filled_price": fields.get("filled_price"),
        "side": None,
        "price": None,
        "info": {
            "type": "order_update",
            "product_id": PRODUCT_ID,
            "digest": digest,
            "reason": reason,
            "amount": fields.get("amount", "0"),
            "filled_qty": fields.get("filled_qty"),
            "filled_price": fields.get("filled_price"),
        },
    }


async def test_stream_order_update_merges_cached_details(
    factory: RecordingFactory,
) -> None:
    adapter, _exchange, digest = await _place_and_cache(factory)
    behavior = adapter._behavior
    entry = _order_update(digest, "placed", amount=_x18("0.5"))

    record = behavior.translate_stream_order(
        entry,
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )

    assert record is not None
    assert record.client_order_id == CLIENT_ORDER_ID
    assert record.side is OrderSide.BUY
    assert record.price == Decimal("30000.1")
    assert record.quantity == Decimal("0.5")
    assert record.status is OrderStatus.OPEN


async def test_stream_order_update_fill_closes_the_order(
    factory: RecordingFactory,
) -> None:
    adapter, _exchange, digest = await _place_and_cache(factory)
    behavior = adapter._behavior
    entry = _order_update(
        digest,
        "filled",
        filled_qty=_x18("0.5"),
        filled_price=_x18("30000.0"),
    )

    record = behavior.translate_stream_order(
        entry,
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )

    assert record is not None
    assert record.status is OrderStatus.FILLED
    assert record.filled_quantity == Decimal("0.5")


async def test_stream_order_update_without_cache_is_skipped(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    entry = _order_update("0x" + "ab" * 32, "placed", amount=_x18("0.5"))

    record = adapter._behavior.translate_stream_order(
        entry,
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )

    assert record is None


async def test_stream_position_change_synthesizes_the_leg_id(
    factory: RecordingFactory,
) -> None:
    adapter, _ = await connected(factory)
    entry = {
        "symbol": SYMBOL,
        "side": "long",
        "contracts": 0.0031,
        "entryPrice": 30000.0,
        "timestamp": int(NOW.timestamp() * 1000),
        "info": {"type": "position_change", "amount": _x18("0.0031"), "reason": "match_orders"},
    }

    position = adapter._behavior.translate_stream_position(
        entry,
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
    )

    assert position.position_id == POSITION_ID
    assert position.quantity == Decimal("0.0031")


async def test_stream_fill_resolves_the_session_uuid(factory: RecordingFactory) -> None:
    adapter, _exchange, digest = await _place_and_cache(factory)
    trade = {
        "id": "212095277",
        "order": digest,
        "symbol": SYMBOL,
        "side": "buy",
        "amount": 0.5,
        "price": 30000.0,
        "fee": {"cost": 0.01, "currency": "USDT0"},
        "timestamp": int(NOW.timestamp() * 1000),
        "info": {"order_digest": digest, "submission_idx": "212095277"},
    }

    cid = adapter._behavior.resolve_fill_client_order_id(trade, {})

    assert cid == CLIENT_ORDER_ID
