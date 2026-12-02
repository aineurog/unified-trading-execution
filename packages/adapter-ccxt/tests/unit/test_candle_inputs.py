"""Candle input semantics the core ATR path relies on.

Core owns warmup, gap, and staleness policy. These tests pin what the CCXT
adapter guarantees around that policy: only closed bars cross the boundary,
gaps stay visible, stale history is not silently discarded, and a transport
failure is never reported as an empty candle list.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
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
from unified_trading_execution.errors import PlatformConnectionError
from unified_trading_execution.trailing.types import CandleTimeframe
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument

BTC_USD_SPOT = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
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

SPOT_REGISTRY = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=ExchangeProfileKey("kraken", CcxtMarketType.SPOT),
            status=CertificationStatus.MOCK_TESTED,
        ),
    )
)


def utc_now_ms() -> datetime:
    current = datetime.now(UTC)
    return current.replace(microsecond=(current.microsecond // 1000) * 1000)


def row(open_time: datetime, price: str = "100") -> list[object]:
    return [int(open_time.timestamp() * 1000), price, price, price, price, "1"]


def closed_rows(count: int, *, end: datetime) -> list[list[object]]:
    return [row(end - timedelta(minutes=count - index)) for index in range(count)]


class FakeCandleExchange:
    urls: ClassVar[dict[str, Any]] = {
        "api": "https://api.example",
        "test": "https://test.example",
    }
    rateLimit = 1000

    def __init__(self, parameters: dict[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {"BTC/USD": dict(SPOT_MARKET)}
        self.precisionMode = 4
        self.timeframes: dict[str, object] | None = {"1m": "1m"}
        self.calls: list[tuple[Any, ...]] = []
        self.rows: list[list[object]] = []
        self.ohlcv_error: Exception | None = None

    async def load_markets(self) -> None:
        pass

    async def close(self) -> None:
        pass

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
        selected = [row for row in self.rows if since is None or int(row[0]) >= since]
        return [list(item) for item in (selected[-limit:] if limit is not None else selected)]


def install(monkeypatch: pytest.MonkeyPatch) -> list[FakeCandleExchange]:
    instances: list[FakeCandleExchange] = []

    def factory(parameters: dict[str, Any]) -> FakeCandleExchange:
        instance = FakeCandleExchange(parameters)
        instances.append(instance)
        return instance

    monkeypatch.setattr(ccxt_async, "kraken", factory)
    return instances


async def connected(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[CcxtAdapter, FakeCandleExchange]:
    instances = install(monkeypatch)
    adapter = CcxtAdapter(
        CcxtConfig("kraken", market_type=CcxtMarketType.SPOT),
        profile_registry=SPOT_REGISTRY,
    )
    await adapter.connect()
    return adapter, instances[0]


async def test_forming_bar_is_not_returned(monkeypatch: pytest.MonkeyPatch) -> None:
    now = utc_now_ms()
    adapter, exchange = await connected(monkeypatch)
    exchange.rows = [*closed_rows(3, end=now - timedelta(minutes=1)), row(now)]

    candles = await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=5)

    assert len(candles) == 3
    assert candles[-1].close_time == now - timedelta(minutes=1)


async def test_warmup_returns_the_requested_closed_bars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = utc_now_ms()
    adapter, exchange = await connected(monkeypatch)
    exchange.rows = [*closed_rows(10, end=now - timedelta(minutes=1)), row(now)]

    candles = await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=10)

    assert len(candles) == 10
    assert candles[0].open_time == now - timedelta(minutes=11)
    assert candles[-1].close_time == now - timedelta(minutes=1)


async def test_gap_is_preserved_without_fabrication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = utc_now_ms()
    adapter, exchange = await connected(monkeypatch)
    exchange.rows = [
        row(now - timedelta(minutes=4)),
        row(now - timedelta(minutes=3)),
        row(now - timedelta(minutes=1)),
    ]

    candles = await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=4)

    assert len(candles) == 3
    assert candles[2].open_time - candles[1].open_time == timedelta(minutes=2)


async def test_stale_history_is_passed_through(monkeypatch: pytest.MonkeyPatch) -> None:
    stale_end = utc_now_ms() - timedelta(hours=10)
    adapter, exchange = await connected(monkeypatch)
    exchange.rows = closed_rows(3, end=stale_end)

    candles = await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=3)

    assert len(candles) == 3
    assert candles[-1].close_time == stale_end


async def test_transport_failure_is_never_an_empty_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(monkeypatch)
    exchange.ohlcv_error = ccxt_errors.NetworkError("venue unavailable")

    with pytest.raises(PlatformConnectionError):
        await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=3)


async def test_malformed_rows_do_not_abort_the_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = utc_now_ms()
    adapter, exchange = await connected(monkeypatch)
    exchange.rows = [
        row(now - timedelta(minutes=2)),
        ["not-a-timestamp", "1", "1", "1", "1", "1"],
        row(now - timedelta(minutes=1)),
        row(now),
    ]

    candles = await adapter.fetch_candles(BTC_USD_SPOT, CandleTimeframe.M1, limit=4)

    assert [candle.open_time for candle in candles] == [
        now - timedelta(minutes=2),
        now - timedelta(minutes=1),
    ]
