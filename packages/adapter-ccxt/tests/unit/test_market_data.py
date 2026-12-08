"""Ticker, capability, and OHLCV translation tests for the CCXT adapter."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.market_data import parse_ohlcv, parse_ticker
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.errors import (
    PlatformConnectionError,
    PlatformError,
    UnsupportedOrderTypeError,
)
from unified_trading_execution.trailing.types import CandleTimeframe, TrailingBasis
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)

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


def candle_rows(
    count: int,
    *,
    span_seconds: int = 60,
    end: datetime | None = None,
    overrides: list[list[object]] | None = None,
) -> list[list[object]]:
    end = end if end is not None else datetime.now(UTC)
    rows = [
        [
            int((end - timedelta(seconds=span_seconds * (count - index))).timestamp() * 1000),
            "100",
            "110",
            "90",
            "105",
            "1",
        ]
        for index in range(count)
    ]
    return rows + list(overrides or [])


class FakeMarketExchange:
    urls: ClassVar[dict[str, Any]] = {
        "api": "https://api.example",
        "test": "https://test.example",
    }
    rateLimit = 1000

    def __init__(self, parameters: dict[str, Any], market: dict[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {market["symbol"]: dict(market)}
        self.precisionMode = 4
        self.timeframes: dict[str, object] | None = {
            "1m": "1m",
            "5m": "5m",
            "15m": "15m",
            "1h": "1h",
            "4h": "4h",
            "1d": "1d",
        }
        self.calls: list[tuple[Any, ...]] = []
        self.ticker: dict[str, object] | None = {}
        self.rows: list[list[object]] = []
        self.ohlcv_override: object | None = None
        self.ohlcv_error: Exception | None = None
        self.ignore_since = False

    async def load_markets(self) -> None:
        self.calls.append(("load_markets",))

    async def close(self) -> None:
        self.calls.append(("close",))

    async def fetch_ticker(self, symbol: str) -> Any:
        self.calls.append(("fetch_ticker", symbol))
        return dict(self.ticker) if self.ticker is not None else None

    async def fetch_ohlcv(
        self,
        symbol: str,
        timeframe: str = "1m",
        since: int | None = None,
        limit: int | None = None,
        params: dict[str, object] | None = None,
    ) -> Any:
        self.calls.append(("fetch_ohlcv", symbol, timeframe, since, limit))
        if self.ohlcv_error is not None:
            raise self.ohlcv_error
        if self.ohlcv_override is not None:
            return self.ohlcv_override
        if since is not None and not self.ignore_since:
            selected = [row for row in self.rows if int(row[0]) >= since]
            selected = selected[:limit] if limit is not None else selected
        else:
            selected = self.rows[-limit:] if limit is not None else list(self.rows)
        return [list(row) for row in selected]


class RecordingFactory:
    def __init__(self, market: dict[str, Any]) -> None:
        self.market = market
        self.instances: list[FakeMarketExchange] = []

    def __call__(self, parameters: dict[str, Any]) -> FakeMarketExchange:
        instance = FakeMarketExchange(parameters, self.market)
        self.instances.append(instance)
        return instance


def install(monkeypatch: pytest.MonkeyPatch, market: dict[str, Any]) -> RecordingFactory:
    recording = RecordingFactory(market)
    monkeypatch.setattr(ccxt_async, "kraken", recording)
    return recording


async def connected(
    recording: RecordingFactory,
    *,
    market_type: CcxtMarketType = CcxtMarketType.SPOT,
    subtype: str | None = None,
    registry: CcxtProfileRegistry = SPOT_REGISTRY,
) -> tuple[CcxtAdapter, FakeMarketExchange]:
    config = CcxtConfig("kraken", market_type=market_type, subtype=subtype)
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


# ---------------------------------------------------------------------------
# Pure translation
# ---------------------------------------------------------------------------


def test_ticker_maps_bid_ask_and_last() -> None:
    ticker = parse_ticker({"bid": "100.5", "ask": "100.75", "last": "100.6"}, derivative=False)

    assert ticker is not None
    assert ticker.bid == Decimal("100.5")
    assert ticker.ask == Decimal("100.75")
    assert ticker.last == Decimal("100.6")
    assert ticker.mark is None


def test_derivative_ticker_maps_mark() -> None:
    ticker = parse_ticker(
        {"bid": "100", "ask": "101", "last": "100.5", "mark": "100.4"},
        derivative=True,
    )

    assert ticker is not None
    assert ticker.mark == Decimal("100.4")


def test_derivative_ticker_prefers_mark_price_over_legacy_mark() -> None:
    ticker = parse_ticker(
        {"last": "100.5", "markPrice": "100.4", "mark": "99"},
        derivative=True,
    )

    assert ticker is not None
    assert ticker.mark == Decimal("100.4")


def test_spot_ticker_ignores_mark() -> None:
    ticker = parse_ticker({"last": "100", "mark": "100.4"}, derivative=False)

    assert ticker is not None
    assert ticker.mark is None


def test_ticker_without_any_price_is_absent() -> None:
    assert parse_ticker({"bid": None, "ask": "", "last": "0"}, derivative=False) is None
    assert parse_ticker(None, derivative=False) is None


def test_ticker_missing_fields_stay_none() -> None:
    ticker = parse_ticker({"last": "100"}, derivative=False)

    assert ticker is not None
    assert ticker.bid is None
    assert ticker.ask is None
    assert ticker.last == Decimal("100")


def test_non_mapping_ticker_is_rejected() -> None:
    with pytest.raises(PlatformError, match="not a mapping"):
        parse_ticker([1, 2], derivative=False)


def test_invalid_ticker_price_is_rejected() -> None:
    with pytest.raises(PlatformError, match="bid"):
        parse_ticker({"bid": "lots"}, derivative=False)


def test_negative_ticker_price_is_rejected() -> None:
    with pytest.raises(PlatformError, match="negative bid"):
        parse_ticker({"bid": "-1"}, derivative=False)


def test_ohlcv_rows_are_sorted_and_deduplicated() -> None:
    opening = NOW - timedelta(minutes=2)
    rows = [
        [int((opening + timedelta(minutes=1)).timestamp() * 1000), "2", "2", "2", "2", "1"],
        [int(opening.timestamp() * 1000), "1", "1", "1", "1", "1"],
        [int(opening.timestamp() * 1000), "1.5", "1.5", "1.5", "1.5", "1"],
    ]

    candles = parse_ohlcv(rows, timeframe=CandleTimeframe.M1, now=NOW)

    assert [candle.open_time for candle in candles] == [
        opening,
        opening + timedelta(minutes=1),
    ]
    assert candles[0].open == Decimal("1.5")


def test_ohlcv_drops_the_forming_bar() -> None:
    closed = NOW - timedelta(minutes=1)
    rows = [
        [int(closed.timestamp() * 1000), "1", "1", "1", "1", "1"],
        [int(NOW.timestamp() * 1000), "1", "1", "1", "1", "1"],
    ]

    candles = parse_ohlcv(rows, timeframe=CandleTimeframe.M1, now=NOW)

    assert [candle.open_time for candle in candles] == [closed]


def test_ohlcv_skips_a_malformed_row() -> None:
    opening = NOW - timedelta(minutes=1)
    rows = [
        [int(opening.timestamp() * 1000), "1", "1", "1", "1", "1"],
        ["not-a-timestamp", "1", "1", "1", "1", "1"],
    ]

    candles = parse_ohlcv(rows, timeframe=CandleTimeframe.M1, now=NOW)

    assert len(candles) == 1


def test_ohlcv_non_list_response_is_rejected() -> None:
    with pytest.raises(PlatformError, match="not a list"):
        parse_ohlcv({"open": 1}, timeframe=CandleTimeframe.M1, now=NOW)


def test_ohlcv_naive_now_is_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_ohlcv([], timeframe=CandleTimeframe.M1, now=datetime(2026, 12, 2, 12, 0))


# ---------------------------------------------------------------------------
# Adapter wiring
# ---------------------------------------------------------------------------


async def test_fetch_ticker_uses_the_unified_symbol(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.ticker = {"bid": "100", "ask": "101", "last": "100.5"}

    ticker = await adapter.fetch_ticker(BTC_USD_SPOT)

    assert ticker is not None
    assert ticker.last == Decimal("100.5")
    assert ("fetch_ticker", "BTC/USD") in exchange.calls


async def test_derivative_fetch_ticker_includes_mark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(
        install(monkeypatch, SWAP_MARKET),
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        registry=SWAP_REGISTRY,
    )
    exchange.ticker = {"bid": "100", "ask": "101", "last": "100.5", "mark": "100.4"}

    ticker = await adapter.fetch_ticker(BTC_USD_SWAP)

    assert ticker is not None
    assert ticker.mark == Decimal("100.4")


async def test_capability_declares_spot_bases_and_timeframes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(install(monkeypatch, SPOT_MARKET))

    capability = adapter.market_data_capability(BTC_USD_SPOT)

    assert capability.ticker_bases == frozenset(
        {TrailingBasis.LAST, TrailingBasis.BID, TrailingBasis.ASK}
    )
    assert capability.candle_timeframes == frozenset(
        {
            CandleTimeframe.M1,
            CandleTimeframe.M5,
            CandleTimeframe.M15,
            CandleTimeframe.H1,
            CandleTimeframe.H4,
            CandleTimeframe.D1,
        }
    )
    assert capability.streaming_ticker is False


async def test_capability_adds_mark_for_derivatives(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(
        install(monkeypatch, SWAP_MARKET),
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        registry=SWAP_REGISTRY,
    )

    capability = adapter.market_data_capability(BTC_USD_SWAP)

    assert TrailingBasis.MARK in capability.ticker_bases


def test_capability_is_empty_before_connect() -> None:
    adapter = CcxtAdapter(
        CcxtConfig("kraken", market_type=CcxtMarketType.SPOT),
        profile_registry=SPOT_REGISTRY,
    )

    capability = adapter.market_data_capability(BTC_USD_SPOT)

    assert capability.ticker_bases == frozenset()
    assert capability.candle_timeframes == frozenset()


async def test_unsupported_timeframe_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, _ = await connected(install(monkeypatch, SPOT_MARKET))

    with pytest.raises(UnsupportedOrderTypeError, match="8h"):
        await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.H8, limit=2)


async def test_missing_timeframes_map_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.timeframes = None

    with pytest.raises(PlatformConnectionError, match="timeframes"):
        await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=2)


async def test_non_list_ohlcv_response_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.ohlcv_override = {"bad": True}

    with pytest.raises(PlatformError, match="not a list"):
        await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=2)


async def test_fetch_candles_pages_older_history(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.rows = candle_rows(700)

    candles = await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=600)

    assert len(candles) == 600
    assert candles == sorted(candles, key=lambda candle: candle.open_time)
    calls = [call for call in exchange.calls if call[0] == "fetch_ohlcv"]
    assert len(calls) == 2
    assert calls[0][3] is None
    assert calls[1][3] is not None


async def test_fetch_candles_stops_when_the_venue_ignores_since(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(install(monkeypatch, SPOT_MARKET))
    exchange.rows = candle_rows(700)
    exchange.ignore_since = True

    candles = await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=600)

    assert len(candles) == 500
    calls = [call for call in exchange.calls if call[0] == "fetch_ohlcv"]
    assert len(calls) == 2


async def test_fetch_candles_requires_a_positive_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(install(monkeypatch, SPOT_MARKET))

    with pytest.raises(ValueError, match="at least 1"):
        await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=0)
