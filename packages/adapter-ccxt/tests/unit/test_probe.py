"""Read only probe tests: evidence, isolation, redaction, and determinism."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest
from ccxt.base import errors as ccxt_errors

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.probe import ProbeStatus, probe_ccxt
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.errors import UteError
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument

CLIENT_ID = "ute-client-1"
PLATFORM_ORDER_ID = "O-1"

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

REGISTRY = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=ExchangeProfileKey("kraken", CcxtMarketType.SPOT),
            status=CertificationStatus.MOCK_TESTED,
            capabilities=frozenset(
                {
                    ProfileCapability.ORDER_TYPES,
                    ProfileCapability.CLIENT_ORDER_ID,
                    ProfileCapability.MARKET_DATA,
                    ProfileCapability.RECONCILIATION,
                }
            ),
        ),
    )
)

WRITE_CALLS = frozenset(
    {
        "create_order",
        "edit_order",
        "cancel_order",
        "cancel_all_orders",
        "set_leverage",
        "set_margin_mode",
        "set_position_mode",
    }
)


class FakeProbeExchange:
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
        self.ticker: dict[str, object] | None = {
            "bid": "100",
            "ask": "101",
            "last": "100.5",
        }
        now = datetime.now(UTC)
        self.rows: list[list[object]] = [
            [
                int((now - timedelta(minutes=2)).timestamp() * 1000),
                "100",
                "110",
                "90",
                "105",
                "1",
            ]
        ]
        self.balance: dict[str, object] = {
            "free": {"USD": "1000"},
            "used": {"USD": "0"},
            "total": {"USD": "1000"},
        }
        self.open_orders: list[dict[str, object]] = [
            {
                "id": PLATFORM_ORDER_ID,
                "clientOrderId": CLIENT_ID,
                "status": "open",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "buy",
                "price": "90",
                "amount": "0.1",
                "filled": "0",
                "timestamp": int(now.timestamp() * 1000),
            }
        ]
        self.trades: list[dict[str, object]] = [
            {
                "id": "T-1",
                "symbol": "BTC/USD",
                "order": PLATFORM_ORDER_ID,
                "side": "buy",
                "price": "100",
                "amount": "0.1",
                "fee": {"cost": "0.01", "currency": "USD"},
                "timestamp": int(now.timestamp() * 1000),
            }
        ]
        self.balance_error: Exception | None = None

    async def load_markets(self) -> None:
        pass

    async def close(self) -> None:
        pass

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
        selected = [row for row in self.rows if since is None or int(row[0]) >= since]
        return [list(row) for row in (selected[-limit:] if limit is not None else selected)]

    async def fetch_balance(self) -> Any:
        self.calls.append(("fetch_balance",))
        if self.balance_error is not None:
            raise self.balance_error
        return dict(self.balance)

    async def fetch_open_orders(
        self,
        symbol: str | None = None,
        since: int | None = None,
        limit: int | None = None,
        params: dict[str, object] | None = None,
    ) -> Any:
        self.calls.append(("fetch_open_orders",))
        return [dict(entry) for entry in self.open_orders]

    async def fetch_my_trades(
        self,
        symbol: str | None = None,
        since: int | None = None,
        limit: int | None = None,
        params: dict[str, object] | None = None,
    ) -> Any:
        self.calls.append(("fetch_my_trades",))
        return [dict(entry) for entry in self.trades]

    async def fetch_closed_orders(
        self,
        symbol: str | None = None,
        since: int | None = None,
        limit: int | None = None,
        params: dict[str, object] | None = None,
    ) -> Any:
        self.calls.append(("fetch_closed_orders",))
        return []

    async def create_order(self, *args: object, **kwargs: object) -> Any:
        self.calls.append(("create_order",))
        raise AssertionError("probe placed an order")

    async def edit_order(self, *args: object, **kwargs: object) -> Any:
        self.calls.append(("edit_order",))
        raise AssertionError("probe edited an order")

    async def cancel_order(self, *args: object, **kwargs: object) -> Any:
        self.calls.append(("cancel_order",))
        raise AssertionError("probe cancelled an order")

    async def cancel_all_orders(self, *args: object, **kwargs: object) -> Any:
        self.calls.append(("cancel_all_orders",))
        raise AssertionError("probe cancelled orders")

    async def set_leverage(self, *args: object, **kwargs: object) -> Any:
        self.calls.append(("set_leverage",))
        raise AssertionError("probe changed leverage")

    async def set_margin_mode(self, *args: object, **kwargs: object) -> Any:
        self.calls.append(("set_margin_mode",))
        raise AssertionError("probe changed margin mode")

    async def set_position_mode(self, *args: object, **kwargs: object) -> Any:
        self.calls.append(("set_position_mode",))
        raise AssertionError("probe changed position mode")


def install(monkeypatch: pytest.MonkeyPatch) -> list[FakeProbeExchange]:
    instances: list[FakeProbeExchange] = []

    def factory(parameters: dict[str, Any]) -> FakeProbeExchange:
        instance = FakeProbeExchange(parameters)
        instances.append(instance)
        return instance

    monkeypatch.setattr(ccxt_async, "kraken", factory)
    return instances


async def connected(
    monkeypatch: pytest.MonkeyPatch,
    *,
    api_key: str = "",
    api_secret: str = "",
) -> tuple[CcxtAdapter, FakeProbeExchange]:
    instances = install(monkeypatch)
    adapter = CcxtAdapter(
        CcxtConfig(
            "kraken",
            market_type=CcxtMarketType.SPOT,
            api_key=api_key,
            api_secret=api_secret,
        ),
        profile_registry=REGISTRY,
    )
    await adapter.connect()
    return adapter, instances[0]


async def test_probe_reports_read_evidence(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, _ = await connected(monkeypatch)

    report = await probe_ccxt(adapter, instruments=[BTC_USD_SPOT])

    assert report.profile_key == ExchangeProfileKey("kraken", CcxtMarketType.SPOT)
    assert report.certification_status is CertificationStatus.MOCK_TESTED
    assert report.check("instrument:BTC") is not None
    assert report.check("instrument:BTC").status is ProbeStatus.AVAILABLE
    assert report.check("ticker:BTC").status is ProbeStatus.AVAILABLE
    assert "prices:" in report.check("ticker:BTC").detail
    assert report.check("candles:BTC").status is ProbeStatus.AVAILABLE
    assert report.check("balances").status is ProbeStatus.AVAILABLE
    assert report.check("positions").status is ProbeStatus.NOT_APPLICABLE
    assert report.check("open_orders").status is ProbeStatus.AVAILABLE
    assert report.check("fills").status is ProbeStatus.AVAILABLE
    assert report.check("client_order_id").status is ProbeStatus.AVAILABLE


async def test_probe_labels_a_missing_quote(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, exchange = await connected(monkeypatch)
    exchange.ticker = {}

    report = await probe_ccxt(adapter, instruments=[BTC_USD_SPOT])

    ticker = report.check("ticker:BTC")
    assert ticker is not None
    assert ticker.status is ProbeStatus.UNAVAILABLE
    assert ticker.detail == "no live quote"


async def test_probe_labels_missing_evidence(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, exchange = await connected(monkeypatch)
    exchange.open_orders = []
    exchange.trades = []

    report = await probe_ccxt(adapter)

    market_data = report.check("market_data")
    assert market_data is not None
    assert market_data.status is ProbeStatus.NOT_TESTED
    assert report.check("open_orders").detail == "0 open orders visible"
    assert report.check("fills").detail == "0 client IDs with fills"
    assert report.check("client_order_id").status is ProbeStatus.NOT_TESTED


async def test_probe_reports_a_private_read_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(monkeypatch)
    exchange.balance_error = ccxt_errors.NetworkError("venue down")

    report = await probe_ccxt(adapter, instruments=[BTC_USD_SPOT])

    balances = report.check("balances")
    assert balances is not None
    assert balances.status is ProbeStatus.UNAVAILABLE
    assert balances.detail == "failed: PlatformConnectionError: venue down"
    assert report.check("ticker:BTC").status is ProbeStatus.AVAILABLE


async def test_probe_is_deterministic(monkeypatch: pytest.MonkeyPatch) -> None:
    adapter, _ = await connected(monkeypatch)

    first = await probe_ccxt(adapter, instruments=[BTC_USD_SPOT])
    second = await probe_ccxt(adapter, instruments=[BTC_USD_SPOT])

    assert first == second
    assert first.as_rows() == second.as_rows()


async def test_probe_redacts_secrets_and_never_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(
        monkeypatch,
        api_key="kraken-key-SECRET",
        api_secret="kraken-secret-SECRET",
    )

    report = await probe_ccxt(adapter, instruments=[BTC_USD_SPOT])

    rendered = f"{report!r}{report.as_rows()}"
    assert "SECRET" not in rendered
    assert not {call[0] for call in exchange.calls} & WRITE_CALLS


async def test_probe_requires_a_connected_adapter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    install(monkeypatch)
    adapter = CcxtAdapter(
        CcxtConfig("kraken", market_type=CcxtMarketType.SPOT),
        profile_registry=REGISTRY,
    )

    with pytest.raises(UteError, match="connected"):
        await probe_ccxt(adapter)
