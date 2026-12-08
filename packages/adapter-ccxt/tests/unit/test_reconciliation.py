"""Open order, fill, and snapshot reconciliation tests."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest
from ccxt.base import errors as ccxt_errors

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.ccxt.reconciliation import (
    fetch_pages,
    fill_client_order_id,
    linked_algo_client_map,
    linked_algo_order_id,
    order_id_client_map,
    to_platform_order_snapshot,
    translate_open_order,
    translate_trade,
)
from unified_trading_execution.errors import PlatformError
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
)

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
CLIENT_ORDER_ID = "6d1b345e-2821-40e2-ad83-4ecb18a06876"
OKX_CLIENT_ORDER_ID = CLIENT_ORDER_ID.replace("-", "")
PLATFORM_ORDER_ID = "O45M52-BFD5S-YXKQOU"

BTC_USD_SPOT = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
)
BTC_USD_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.FUTURES,
    currency="USD",
    multiplier=1,
    platform_symbol="BTC/USD:USD",
)

SPOT_MARKET: dict[str, Any] = {
    "id": "XXBTZUSD",
    "symbol": "BTC/USD",
    "base": "BTC",
    "quote": "USD",
    "settle": None,
    "type": "spot",
    "spot": True,
    "swap": False,
    "future": False,
    "active": True,
    "contract": False,
    "contractSize": None,
    "linear": None,
    "inverse": None,
    "expiry": None,
    "precision": {"amount": 1e-08, "price": 0.1},
    "limits": {"amount": {"min": 6e-05, "max": None}, "price": {"min": None, "max": None}},
}

SWAP_MARKET: dict[str, Any] = {
    "id": "PF_XBTUSD",
    "symbol": "BTC/USD:USD",
    "base": "BTC",
    "quote": "USD",
    "settle": "USD",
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
    "precision": {"amount": 0.001, "price": 0.5},
    "limits": {"amount": {"min": 0.001, "max": None}, "price": {"min": None, "max": None}},
}


def spec_registry(*keys: ExchangeProfileKey) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        tuple(ProfileCertification(key=key, status=CertificationStatus.MOCK_TESTED) for key in keys)
    )


SPOT_REGISTRY = spec_registry(ExchangeProfileKey("kraken", CcxtMarketType.SPOT))
SWAP_REGISTRY = spec_registry(ExchangeProfileKey("kraken", CcxtMarketType.SWAP, "linear"))


# ---------------------------------------------------------------------------
# Pure translators
# ---------------------------------------------------------------------------


def open_order_entry(**overrides: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "id": PLATFORM_ORDER_ID,
        "clientOrderId": CLIENT_ORDER_ID,
        "status": "open",
        "symbol": "BTC/USD",
        "type": "limit",
        "side": "buy",
        "price": "30000.1",
        "amount": "0.5",
        "filled": "0",
        "timeInForce": None,
        "timestamp": int(NOW.timestamp() * 1000),
    }
    entry.update(overrides)
    return entry


def okx_order_entry(**overrides: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "id": "ALGO-1",
        "clientOrderId": None,
        "status": "open",
        "symbol": "BTC/USD:USD",
        "type": "limit",
        "side": "buy",
        "price": "30000.1",
        "amount": "0.5",
        "filled": "0",
        "timestamp": int(NOW.timestamp() * 1000),
        "info": {"state": "live", "clOrdId": OKX_CLIENT_ORDER_ID},
    }
    entry.update(overrides)
    return entry


def trade_entry(**overrides: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "id": "T-1",
        "symbol": "BTC/USD",
        "order": PLATFORM_ORDER_ID,
        "side": "buy",
        "price": "30000.1",
        "amount": "0.5",
        "fee": {"cost": "0.25", "currency": "USD"},
        "timestamp": int(NOW.timestamp() * 1000),
    }
    entry.update(overrides)
    return entry


def test_open_limit_order_maps_to_record() -> None:
    order = translate_open_order(open_order_entry(), instrument=BTC_USD_SPOT, fallback_time=NOW)

    assert order is not None
    assert order.client_order_id == CLIENT_ORDER_ID
    assert order.platform_order_id == PLATFORM_ORDER_ID
    assert order.order_type is OrderType.LIMIT
    assert order.side is OrderSide.BUY
    assert order.quantity == Decimal("0.5")
    assert order.price == Decimal("30000.1")
    assert order.stop_price is None
    assert order.time_in_force is TimeInForce.GTC
    assert order.status is OrderStatus.OPEN
    assert order.correlation_id == CLIENT_ORDER_ID
    assert order.created_at == NOW
    assert order.updated_at == NOW


def test_market_order_has_no_price() -> None:
    order = translate_open_order(
        open_order_entry(type="market", price=None),
        instrument=BTC_USD_SPOT,
        fallback_time=NOW,
    )

    assert order is not None
    assert order.order_type is OrderType.MARKET
    assert order.price is None


def test_stop_loss_market_order_maps_to_stop() -> None:
    order = translate_open_order(
        open_order_entry(type="market", price=None, stopLossPrice="29000"),
        instrument=BTC_USD_SPOT,
        fallback_time=NOW,
    )

    assert order is not None
    assert order.order_type is OrderType.STOP
    assert order.stop_price == Decimal("29000")
    assert order.price is None


def test_stop_loss_limit_order_maps_to_stop_limit() -> None:
    order = translate_open_order(
        open_order_entry(type="limit", stopLossPrice="29000"),
        instrument=BTC_USD_SPOT,
        fallback_time=NOW,
    )

    assert order is not None
    assert order.order_type is OrderType.STOP_LIMIT
    assert order.stop_price == Decimal("29000")


def test_trigger_price_is_accepted_as_stop_price() -> None:
    order = translate_open_order(
        open_order_entry(type="market", price=None, triggerPrice="28500"),
        instrument=BTC_USD_SPOT,
        fallback_time=NOW,
    )

    assert order is not None
    assert order.stop_price == Decimal("28500")


def test_take_profit_order_is_skipped() -> None:
    order = translate_open_order(
        open_order_entry(takeProfitPrice="35000"),
        instrument=BTC_USD_SPOT,
        fallback_time=NOW,
    )

    assert order is None


def test_order_without_client_id_is_namespaced_under_venue_id() -> None:
    order = translate_open_order(
        open_order_entry(clientOrderId=None),
        instrument=BTC_USD_SPOT,
        fallback_time=NOW,
    )

    assert order is not None
    assert order.client_order_id == f"ccxt-{PLATFORM_ORDER_ID}"


def test_explicit_time_in_force_is_mapped() -> None:
    order = translate_open_order(
        open_order_entry(timeInForce="IOC"),
        instrument=BTC_USD_SPOT,
        fallback_time=NOW,
    )

    assert order is not None
    assert order.time_in_force is TimeInForce.IOC


def test_unknown_time_in_force_is_rejected() -> None:
    with pytest.raises(PlatformError, match="time in force"):
        translate_open_order(
            open_order_entry(timeInForce="DAYBREAK"),
            instrument=BTC_USD_SPOT,
            fallback_time=NOW,
        )


def test_unknown_order_type_is_rejected() -> None:
    with pytest.raises(PlatformError, match="unsupported type"):
        translate_open_order(
            open_order_entry(type="trailing-stop"),
            instrument=BTC_USD_SPOT,
            fallback_time=NOW,
        )


def test_unknown_side_is_rejected() -> None:
    with pytest.raises(PlatformError, match="unknown side"):
        translate_open_order(
            open_order_entry(side=None),
            instrument=BTC_USD_SPOT,
            fallback_time=NOW,
        )


def test_limit_order_without_price_is_rejected() -> None:
    with pytest.raises(PlatformError, match="missing a price"):
        translate_open_order(
            open_order_entry(price=None),
            instrument=BTC_USD_SPOT,
            fallback_time=NOW,
        )


def test_order_without_amount_is_rejected() -> None:
    with pytest.raises(PlatformError, match="amount"):
        translate_open_order(
            open_order_entry(amount=None),
            instrument=BTC_USD_SPOT,
            fallback_time=NOW,
        )


def test_reduce_only_flag_is_parsed() -> None:
    order = translate_open_order(
        open_order_entry(reduceOnly="true"),
        instrument=BTC_USD_SPOT,
        fallback_time=NOW,
    )

    assert order is not None
    assert order.reduce_only is True


def test_trade_maps_to_fill_record() -> None:
    fill = translate_trade(trade_entry(), instrument=BTC_USD_SPOT, client_order_id=CLIENT_ORDER_ID)

    assert fill.platform_fill_id == "T-1"
    assert fill.client_order_id == CLIENT_ORDER_ID
    assert fill.correlation_id == CLIENT_ORDER_ID
    assert fill.fill_quantity == Decimal("0.5")
    assert fill.fill_price == Decimal("30000.1")
    assert fill.fill_timestamp == NOW
    assert fill.fee_currency == "USD"
    assert fill.fee_amount == Decimal("0.25")


def test_trade_without_fee_has_no_fee() -> None:
    fill = translate_trade(trade_entry(fee=None), instrument=BTC_USD_SPOT, client_order_id="c")

    assert fill.fee_currency is None
    assert fill.fee_amount is None


def test_trade_without_timestamp_is_rejected() -> None:
    with pytest.raises(PlatformError, match="timestamp"):
        translate_trade(trade_entry(timestamp=None), instrument=BTC_USD_SPOT, client_order_id="c")


def test_trade_without_id_is_rejected() -> None:
    with pytest.raises(PlatformError, match="trade id"):
        translate_trade(trade_entry(id=""), instrument=BTC_USD_SPOT, client_order_id="c")


def test_trade_with_non_positive_price_is_rejected() -> None:
    with pytest.raises(PlatformError, match="non positive price"):
        translate_trade(trade_entry(price="0"), instrument=BTC_USD_SPOT, client_order_id="c")


def test_snapshot_carries_venue_state_without_core_identity() -> None:
    snapshot = to_platform_order_snapshot(
        open_order_entry(
            status="open",
            info={"status": "partially_filled"},
            filled="0.2",
            average="30000",
        ),
        fallback_time=NOW,
    )

    assert snapshot.platform_order_id == PLATFORM_ORDER_ID
    assert snapshot.platform_client_order_id == CLIENT_ORDER_ID
    assert snapshot.status is OrderStatus.PARTIALLY_FILLED
    assert snapshot.filled_quantity == Decimal("0.2")
    assert snapshot.average_fill_price == Decimal("30000")


def test_snapshot_has_no_client_id_when_venue_omits_it() -> None:
    snapshot = to_platform_order_snapshot(open_order_entry(clientOrderId=None), fallback_time=NOW)

    assert snapshot.platform_client_order_id is None


# ---------------------------------------------------------------------------
# OKX trigger and algo shapes
# ---------------------------------------------------------------------------


def test_okx_regular_order_normalizes_the_client_id() -> None:
    order = translate_open_order(
        okx_order_entry(),
        instrument=BTC_USD_SWAP,
        fallback_time=NOW,
        exchange_id="okx",
    )

    assert order is not None
    assert order.client_order_id == CLIENT_ORDER_ID
    assert order.order_type is OrderType.LIMIT
    assert order.price == Decimal("30000.1")
    assert order.status is OrderStatus.OPEN


def test_okx_regular_order_ignores_attached_stop_fields() -> None:
    order = translate_open_order(
        okx_order_entry(stopLossPrice="29000", takeProfitPrice="35000"),
        instrument=BTC_USD_SWAP,
        fallback_time=NOW,
        exchange_id="okx",
    )

    assert order is not None
    assert order.order_type is OrderType.LIMIT
    assert order.stop_price is None


def test_okx_trigger_market_order_uses_the_raw_trigger_price() -> None:
    order = translate_open_order(
        okx_order_entry(
            type="market",
            price="-1",
            info={
                "ordType": "trigger",
                "triggerPx": "29000",
                "algoClOrdId": OKX_CLIENT_ORDER_ID,
                "state": "live",
            },
        ),
        instrument=BTC_USD_SWAP,
        fallback_time=NOW,
        exchange_id="okx",
    )

    assert order is not None
    assert order.order_type is OrderType.STOP
    assert order.stop_price == Decimal("29000")
    assert order.price is None
    assert order.client_order_id == CLIENT_ORDER_ID


def test_okx_trigger_limit_order_carries_the_order_price() -> None:
    order = translate_open_order(
        okx_order_entry(
            price="28900",
            info={
                "ordType": "trigger",
                "triggerPx": "29000",
                "algoClOrdId": OKX_CLIENT_ORDER_ID,
                "state": "live",
            },
        ),
        instrument=BTC_USD_SWAP,
        fallback_time=NOW,
        exchange_id="okx",
    )

    assert order is not None
    assert order.order_type is OrderType.STOP_LIMIT
    assert order.stop_price == Decimal("29000")
    assert order.price == Decimal("28900")


def test_okx_attached_protection_algo_order_is_skipped() -> None:
    order = translate_open_order(
        okx_order_entry(info={"ordType": "conditional", "state": "live"}),
        instrument=BTC_USD_SWAP,
        fallback_time=NOW,
        exchange_id="okx",
    )

    assert order is None


def test_okx_trigger_without_a_trigger_price_is_rejected() -> None:
    with pytest.raises(PlatformError, match="trigger price"):
        translate_open_order(
            okx_order_entry(
                type="market",
                price="-1",
                info={"ordType": "trigger", "state": "live"},
            ),
            instrument=BTC_USD_SWAP,
            fallback_time=NOW,
            exchange_id="okx",
        )


def test_okx_snapshot_reads_the_raw_state() -> None:
    snapshot = to_platform_order_snapshot(
        okx_order_entry(
            filled="0.2",
            average="30000",
            info={"state": "partially_filled", "clOrdId": OKX_CLIENT_ORDER_ID},
        ),
        fallback_time=NOW,
        exchange_id="okx",
    )

    assert snapshot.platform_order_id == "ALGO-1"
    assert snapshot.platform_client_order_id == CLIENT_ORDER_ID
    assert snapshot.status is OrderStatus.PARTIALLY_FILLED
    assert snapshot.filled_quantity == Decimal("0.2")


def test_okx_snapshot_has_no_client_id_when_absent() -> None:
    snapshot = to_platform_order_snapshot(
        okx_order_entry(info={"state": "live", "clOrdId": ""}),
        fallback_time=NOW,
        exchange_id="okx",
    )

    assert snapshot.platform_client_order_id is None


def test_okx_order_id_map_normalizes_algo_and_regular_ids() -> None:
    mapping = order_id_client_map(
        [
            okx_order_entry(info={"algoClOrdId": OKX_CLIENT_ORDER_ID}),
            okx_order_entry(id="REGULAR", info={"clOrdId": OKX_CLIENT_ORDER_ID}),
        ],
        exchange_id="okx",
    )

    assert mapping == {"ALGO-1": CLIENT_ORDER_ID, "REGULAR": CLIENT_ORDER_ID}


def test_okx_fill_own_client_id_is_normalized() -> None:
    assert (
        fill_client_order_id(trade_entry(clientOrderId=OKX_CLIENT_ORDER_ID), {}, exchange_id="okx")
        == CLIENT_ORDER_ID
    )


def test_okx_fill_joins_through_the_venue_order_id() -> None:
    assert (
        fill_client_order_id(trade_entry(), {PLATFORM_ORDER_ID: CLIENT_ORDER_ID}, exchange_id="okx")
        == CLIENT_ORDER_ID
    )


def test_linked_algo_order_id_reads_the_parent() -> None:
    entry = {"info": {"linkedAlgoOrd": {"algoId": "A1"}}}

    assert linked_algo_order_id(entry) == "A1"
    assert linked_algo_order_id({"info": {}}) is None
    assert linked_algo_order_id({}) is None


def test_linked_algo_client_map_joins_a_fired_trigger_child() -> None:
    children = [
        {"id": "CHILD", "info": {"linkedAlgoOrd": {"algoId": "A1"}}},
        {"id": "ORPHAN", "info": {}},
    ]

    mapping = linked_algo_client_map(children, {"A1": CLIENT_ORDER_ID})

    assert mapping == {"CHILD": CLIENT_ORDER_ID}


def test_order_id_client_map_requires_both_ids() -> None:
    mapping = order_id_client_map(
        [
            {"id": "O1", "clientOrderId": "C1"},
            {"id": "O2", "clientOrderId": None},
            {"clientOrderId": "C3"},
        ]
    )

    assert mapping == {"O1": "C1"}


def test_fill_key_prefers_the_trades_own_client_id() -> None:
    assert (
        fill_client_order_id(trade_entry(clientOrderId="own"), {PLATFORM_ORDER_ID: "joined"})
        == "own"
    )


def test_fill_key_joins_via_venue_order_id() -> None:
    assert (
        fill_client_order_id(trade_entry(), {PLATFORM_ORDER_ID: CLIENT_ORDER_ID}) == CLIENT_ORDER_ID
    )


def test_fill_key_falls_back_to_namespaced_venue_key() -> None:
    assert fill_client_order_id(trade_entry(), {}) == f"ccxt-{PLATFORM_ORDER_ID}"


async def test_fetch_pages_collects_until_a_short_page() -> None:
    pages = {0: [{"id": "1"}, {"id": "2"}], 2: [{"id": "3"}]}

    async def fetch(offset: int) -> object:
        return pages.get(offset, [])

    items = await fetch_pages(fetch, page_size=2, max_pages=5, label="test")

    assert [entry["id"] for entry in items] == ["1", "2", "3"]


async def test_fetch_pages_deduplicates_overlapping_pages() -> None:
    pages = {0: [{"id": "1"}, {"id": "2"}], 2: [{"id": "2"}, {"id": "3"}]}

    async def fetch(offset: int) -> object:
        return pages.get(offset, [])

    items = await fetch_pages(fetch, page_size=2, max_pages=5, label="test")

    assert [entry["id"] for entry in items] == ["1", "2", "3"]


async def test_fetch_pages_rejects_a_non_list_page() -> None:
    async def fetch(offset: int) -> object:
        return {"id": "1"}

    with pytest.raises(PlatformError, match="did not return a list"):
        await fetch_pages(fetch, page_size=2, max_pages=2, label="test")


async def test_fetch_pages_rejects_a_non_mapping_entry() -> None:
    async def fetch(offset: int) -> object:
        return [1, 2]

    with pytest.raises(PlatformError, match="non mapping entry"):
        await fetch_pages(fetch, page_size=2, max_pages=2, label="test")


async def test_fetch_pages_rejects_a_venue_that_ignores_the_offset() -> None:
    async def fetch(offset: int) -> object:
        return [{"id": "1"}, {"id": "2"}]

    with pytest.raises(PlatformError, match="made no progress"):
        await fetch_pages(fetch, page_size=2, max_pages=3, label="test")


async def test_fetch_pages_rejects_exceeding_the_page_budget() -> None:
    counter = {"value": 0}

    async def fetch(offset: int) -> object:
        counter["value"] += 1
        return [{"id": f"{offset}-{counter['value']}"}]

    with pytest.raises(PlatformError, match="exceeded"):
        await fetch_pages(fetch, page_size=1, max_pages=2, label="test")


# ---------------------------------------------------------------------------
# Adapter wiring against a fake venue
# ---------------------------------------------------------------------------


def _page(items: list[Mapping[str, Any]], params: Mapping[str, Any] | None) -> list[dict]:
    offset = int((params or {}).get("ofs", 0) or 0)
    return [dict(entry) for entry in items[offset : offset + 50]]


class FakeAccountExchange:
    urls: ClassVar[dict[str, Any]] = {
        "api": "https://api.example",
        "test": "https://test.example",
    }
    rateLimit = 1000

    def __init__(self, parameters: Mapping[str, Any], market: Mapping[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {market["symbol"]: dict(market)}
        self.precisionMode = 4
        self.calls: list[tuple[str, Any]] = []
        self.balance: Mapping[str, Any] = {}
        self.positions: list[Mapping[str, Any]] = []
        self.open_orders: list[Mapping[str, Any]] = []
        self.closed_orders: list[Mapping[str, Any]] = []
        self.trades: list[Mapping[str, Any]] = []
        self.order_entries: dict[str, Mapping[str, Any]] = {}

    async def load_markets(self) -> None:
        self.calls.append(("load_markets", None))

    async def close(self) -> None:
        self.calls.append(("close", None))

    async def fetch_balance(self) -> Any:
        self.calls.append(("fetch_balance", None))
        return dict(self.balance)

    async def fetch_positions(self) -> Any:
        self.calls.append(("fetch_positions", None))
        return [dict(entry) for entry in self.positions]

    async def fetch_open_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_open_orders", params))
        return _page(self.open_orders, params)

    async def fetch_closed_orders(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_closed_orders", params))
        return _page(self.closed_orders, params)

    async def fetch_my_trades(
        self, symbol: Any = None, since: Any = None, limit: Any = None, params: Any = None
    ) -> Any:
        self.calls.append(("fetch_my_trades", params))
        return _page(self.trades, params)

    async def fetch_order(self, platform_id: str) -> Any:
        self.calls.append(("fetch_order", platform_id))
        entry = self.order_entries.get(platform_id)
        if entry is None:
            raise ccxt_errors.OrderNotFound(platform_id)
        return dict(entry)


class RecordingFactory:
    def __init__(self, market: Mapping[str, Any]) -> None:
        self.market = market
        self.instances: list[FakeAccountExchange] = []

    def __call__(self, parameters: Mapping[str, Any]) -> FakeAccountExchange:
        instance = FakeAccountExchange(parameters, self.market)
        self.instances.append(instance)
        return instance


def install(monkeypatch: pytest.MonkeyPatch, market: Mapping[str, Any]) -> RecordingFactory:
    recording = RecordingFactory(market)
    monkeypatch.setattr(ccxt_async, "kraken", recording)
    return recording


async def connected(
    recording: RecordingFactory,
    *,
    market_type: CcxtMarketType = CcxtMarketType.SPOT,
    subtype: str | None = None,
    registry: CcxtProfileRegistry = SPOT_REGISTRY,
) -> tuple[CcxtAdapter, FakeAccountExchange]:
    config = CcxtConfig("kraken", market_type=market_type, subtype=subtype)
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


async def test_spot_positions_are_empty_without_a_vendor_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))

    assert await adapter.fetch_positions() == []
    assert all(name != "fetch_positions" for name, _ in exchange.calls)


async def test_derivative_positions_map_each_hedge_leg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(
        install(monkeypatch, SWAP_MARKET),
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        registry=SWAP_REGISTRY,
    )
    exchange.positions = [
        {
            "id": "L1",
            "symbol": "BTC/USD:USD",
            "contracts": "2",
            "contractSize": "1",
            "side": "long",
            "entryPrice": "30000",
            "timestamp": int(NOW.timestamp() * 1000),
        },
        {
            "id": "S1",
            "symbol": "BTC/USD:USD",
            "contracts": "1",
            "contractSize": "1",
            "side": "short",
            "entryPrice": "31000",
            "timestamp": int(NOW.timestamp() * 1000),
        },
        {
            "id": "Z1",
            "symbol": "BTC/USD:USD",
            "contracts": "0",
            "contractSize": "1",
            "side": "long",
            "entryPrice": "0",
        },
    ]

    positions = await adapter.fetch_positions()

    assert [(p.position_id, p.quantity) for p in positions] == [
        ("L1", Decimal("2")),
        ("S1", Decimal("-1")),
    ]


async def test_balances_are_mapped(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.balance = {
        "free": {"BTC": "0.5"},
        "used": {"BTC": "0.1"},
        "total": {"BTC": "0.6"},
    }

    balances = await adapter.fetch_balances()

    assert balances["BTC"].free == Decimal("0.5")
    assert balances["BTC"].total == Decimal("0.6")


async def test_open_orders_are_keyed_by_client_id_and_orphans_survive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.open_orders = [
        open_order_entry(),
        open_order_entry(id="ORPHAN", clientOrderId=None),
        open_order_entry(id="TP", takeProfitPrice="35000"),
    ]

    orders = await adapter.fetch_open_orders()

    assert set(orders) == {CLIENT_ORDER_ID, "ccxt-ORPHAN"}
    assert orders[CLIENT_ORDER_ID].platform_order_id == PLATFORM_ORDER_ID


async def test_fills_join_through_open_orders(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.trades = [trade_entry()]
    exchange.open_orders = [open_order_entry()]

    fills = await adapter.fetch_fills()

    assert set(fills) == {CLIENT_ORDER_ID}
    assert fills[CLIENT_ORDER_ID][0].platform_fill_id == "T-1"


async def test_fills_join_through_closed_orders_when_not_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.trades = [trade_entry()]
    exchange.closed_orders = [open_order_entry(status="closed")]

    fills = await adapter.fetch_fills()

    assert set(fills) == {CLIENT_ORDER_ID}
    assert ("fetch_closed_orders", {"ofs": 0}) in exchange.calls


async def test_unjoinable_fill_keeps_a_namespaced_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.trades = [trade_entry(order="UNKNOWN-ORDER")]

    fills = await adapter.fetch_fills()

    assert set(fills) == {"ccxt-UNKNOWN-ORDER"}
    assert fills["ccxt-UNKNOWN-ORDER"][0].platform_fill_id == "T-1"


async def test_fills_without_trades_return_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, _ = await connected(install(monkeypatch, SPOT_MARKET))

    assert await adapter.fetch_fills() == {}


async def test_fills_respect_a_margin_before_since(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.trades = [trade_entry()]

    await adapter.fetch_fills(since=NOW)

    call = next(params for name, params in exchange.calls if name == "fetch_my_trades")
    assert call == {"ofs": 0}


async def test_platform_snapshot_returns_venue_state(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.order_entries[PLATFORM_ORDER_ID] = open_order_entry(status="open")

    context = _recovery_context(platform_order_id=PLATFORM_ORDER_ID)
    snapshot = await adapter.fetch_platform_order_snapshot(context)

    assert snapshot is not None
    assert snapshot.platform_order_id == PLATFORM_ORDER_ID
    assert snapshot.platform_client_order_id == CLIENT_ORDER_ID


async def test_platform_snapshot_is_none_when_the_order_is_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(install(monkeypatch, SPOT_MARKET))

    assert await adapter.fetch_platform_order_snapshot(_recovery_context()) is None


def _recovery_context(*, platform_order_id: str | None = None) -> OrderRecoveryContext:
    intent = OrderSubmissionIntent(
        client_order_id=CLIENT_ORDER_ID,
        correlation_id="correlation",
        instrument=BTC_USD_SPOT,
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
        submitted_at=NOW - timedelta(minutes=1),
        updated_at=NOW - timedelta(minutes=1),
        platform_order_id=platform_order_id,
    )
    return OrderRecoveryContext(intent=intent)


# ---------------------------------------------------------------------------
# Bitget linear swap entries
# ---------------------------------------------------------------------------

BTC_USDT_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=1,
    platform_symbol="BTC/USDT:USDT",
)

BITGET_CLIENT_ORDER_ID = CLIENT_ORDER_ID.replace("-", "")


def bitget_order_entry(**overrides: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "id": "881669078313766912",
        "clientOrderId": BITGET_CLIENT_ORDER_ID,
        "status": "open",
        "symbol": "BTC/USDT:USDT",
        "type": "limit",
        "side": "buy",
        "price": "30000.1",
        "amount": "0.5",
        "filled": "0",
        "timestamp": int(NOW.timestamp() * 1000),
        "info": {"status": "live", "clientOid": BITGET_CLIENT_ORDER_ID},
    }
    entry.update(overrides)
    return entry


def bitget_plan_entry(**overrides: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "id": "PLAN-1",
        "clientOrderId": BITGET_CLIENT_ORDER_ID,
        "status": "open",
        "symbol": "BTC/USDT:USDT",
        "type": "market",
        "side": "sell",
        "price": None,
        "triggerPrice": "29000",
        "amount": "0.5",
        "filled": "0",
        "timestamp": int(NOW.timestamp() * 1000),
        "info": {
            "planType": "normal_plan",
            "planStatus": "not_trigger",
            "clientOid": BITGET_CLIENT_ORDER_ID,
        },
    }
    entry.update(overrides)
    return entry


def test_bitget_regular_order_normalizes_the_client_id() -> None:
    order = translate_open_order(
        bitget_order_entry(),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
        exchange_id="bitget",
    )

    assert order is not None
    assert order.client_order_id == CLIENT_ORDER_ID
    assert order.order_type is OrderType.LIMIT
    assert order.price == Decimal("30000.1")
    assert order.status is OrderStatus.OPEN


def test_bitget_regular_order_falls_back_to_the_raw_client_oid() -> None:
    order = translate_open_order(
        bitget_order_entry(clientOrderId=None),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
        exchange_id="bitget",
    )

    assert order is not None
    assert order.client_order_id == CLIENT_ORDER_ID


def test_bitget_plan_market_order_maps_to_stop() -> None:
    order = translate_open_order(
        bitget_plan_entry(),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
        exchange_id="bitget",
    )

    assert order is not None
    assert order.order_type is OrderType.STOP
    assert order.stop_price == Decimal("29000")
    assert order.price is None
    assert order.client_order_id == CLIENT_ORDER_ID
    assert order.status is OrderStatus.OPEN


def test_bitget_plan_limit_order_maps_to_stop_limit() -> None:
    order = translate_open_order(
        bitget_plan_entry(price="28900", type="limit"),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
        exchange_id="bitget",
    )

    assert order is not None
    assert order.order_type is OrderType.STOP_LIMIT
    assert order.stop_price == Decimal("29000")
    assert order.price == Decimal("28900")


@pytest.mark.parametrize("plan_type", ["pos_loss", "pos_profit", "track_plan", "profit_loss"])
def test_bitget_venue_protection_plans_are_skipped(plan_type: str) -> None:
    order = translate_open_order(
        bitget_plan_entry(info={"planType": plan_type, "planStatus": "not_trigger"}),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
        exchange_id="bitget",
    )

    assert order is None


def test_bitget_uta_protection_strategy_orders_are_skipped() -> None:
    order = translate_open_order(
        bitget_order_entry(
            type="tpsl",
            price=None,
            triggerPrice=None,
            amount=None,
            info={"type": "tpsl", "clientOid": BITGET_CLIENT_ORDER_ID},
        ),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
        exchange_id="bitget",
    )

    assert order is None


def test_bitget_plan_without_a_trigger_price_is_rejected() -> None:
    with pytest.raises(PlatformError, match="trigger price"):
        translate_open_order(
            bitget_plan_entry(triggerPrice=None),
            instrument=BTC_USDT_SWAP,
            fallback_time=NOW,
            exchange_id="bitget",
        )


def test_bitget_plan_without_plan_type_uses_the_regular_shape() -> None:
    order = translate_open_order(
        bitget_plan_entry(
            info={"planStatus": "not_trigger", "clientOid": BITGET_CLIENT_ORDER_ID},
            type="market",
            price=None,
            triggerPrice=None,
            stopLossPrice="29000",
        ),
        instrument=BTC_USDT_SWAP,
        fallback_time=NOW,
        exchange_id="bitget",
    )

    assert order is not None
    assert order.order_type is OrderType.STOP
    assert order.stop_price == Decimal("29000")


def test_bitget_snapshot_reads_the_plan_status() -> None:
    snapshot = to_platform_order_snapshot(
        bitget_plan_entry(
            filled="0.2",
            average="30000",
            info={
                "planType": "normal_plan",
                "planStatus": "triggered",
                "clientOid": BITGET_CLIENT_ORDER_ID,
            },
        ),
        fallback_time=NOW,
        exchange_id="bitget",
    )

    assert snapshot.platform_order_id == "PLAN-1"
    assert snapshot.platform_client_order_id == CLIENT_ORDER_ID
    assert snapshot.status is OrderStatus.FILLED


def test_bitget_order_id_map_normalizes_client_oids() -> None:
    mapping = order_id_client_map(
        [
            bitget_order_entry(),
            bitget_plan_entry(id="PLAN-2"),
        ],
        exchange_id="bitget",
    )

    assert mapping == {
        "881669078313766912": CLIENT_ORDER_ID,
        "PLAN-2": CLIENT_ORDER_ID,
    }


def test_bitget_fill_own_client_id_is_normalized() -> None:
    assert (
        fill_client_order_id(
            trade_entry(clientOrderId=BITGET_CLIENT_ORDER_ID), {}, exchange_id="bitget"
        )
        == CLIENT_ORDER_ID
    )


def test_bitget_fill_joins_through_the_venue_order_id() -> None:
    assert (
        fill_client_order_id(
            trade_entry(order="PLAN-1"), {"PLAN-1": CLIENT_ORDER_ID}, exchange_id="bitget"
        )
        == CLIENT_ORDER_ID
    )
