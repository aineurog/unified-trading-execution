"""Contract tests: no reviewed CCXT profile claims position protection.

Kraken spot has no position legs, and no derivative profile has proven venue
set, get, and clear behavior. These tests pin the honest result: the capability
is unsupported even when a profile records protection evidence, calls never
report a false absence, and position targeting stays unavailable on spot.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import TpSlAttachment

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

ALL_CAPABILITIES = frozenset(ProfileCapability)


class FakeExchange:
    urls: ClassVar[dict[str, Any]] = {
        "api": "https://api.example",
        "test": "https://test.example",
    }
    rateLimit = 1000

    def __init__(self, parameters: dict[str, Any], market: dict[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {market["symbol"]: dict(market)}
        self.precisionMode = 4
        self.timeframes: dict[str, object] | None = {"1m": "1m"}
        self.calls: list[tuple[Any, ...]] = []

    async def load_markets(self) -> None:
        pass

    async def close(self) -> None:
        pass

    async def fetch_positions(self) -> Any:
        self.calls.append(("fetch_positions",))
        return []


def install(monkeypatch: pytest.MonkeyPatch, market: dict[str, Any]) -> list[FakeExchange]:
    instances: list[FakeExchange] = []

    def factory(parameters: dict[str, Any]) -> FakeExchange:
        instance = FakeExchange(parameters, market)
        instances.append(instance)
        return instance

    # These tests certify every capability, including STREAMS, so the adapter
    # builds from ``ccxt.pro``; the fake exposes no watch methods, which keeps
    # the stream capability unavailable without touching the vendor classes.
    import ccxt.pro as ccxt_pro

    monkeypatch.setattr(ccxt_async, "kraken", factory)
    monkeypatch.setattr(ccxt_pro, "kraken", factory)
    return instances


async def connected(
    monkeypatch: pytest.MonkeyPatch,
    market: dict[str, Any],
    *,
    market_type: CcxtMarketType,
    subtype: str | None = None,
) -> tuple[CcxtAdapter, FakeExchange]:
    instances = install(monkeypatch, market)
    key = ExchangeProfileKey("kraken", market_type, subtype)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=key,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=ALL_CAPABILITIES,
            ),
        )
    )
    adapter = CcxtAdapter(
        CcxtConfig("kraken", market_type=market_type, subtype=subtype),
        profile_registry=registry,
    )
    await adapter.connect()
    return adapter, instances[0]


@pytest.mark.parametrize(
    ("market", "market_type", "subtype", "instrument"),
    [
        (SPOT_MARKET, CcxtMarketType.SPOT, None, BTC_USD_SPOT),
        (SWAP_MARKET, CcxtMarketType.SWAP, "linear", BTC_USD_SWAP),
    ],
)
async def test_protection_is_unsupported_even_with_recorded_evidence(
    monkeypatch: pytest.MonkeyPatch,
    market: dict[str, Any],
    market_type: CcxtMarketType,
    subtype: str | None,
    instrument: Instrument,
) -> None:
    adapter, _ = await connected(monkeypatch, market, market_type=market_type, subtype=subtype)

    capability = adapter.position_protection_capability(instrument)
    matrix = adapter.capability_matrix(instrument)

    assert capability.supported is False
    assert capability.can_set_stop is False
    assert capability.can_set_take_profit is False
    assert capability.can_clear_stop is False
    assert capability.can_clear_take_profit is False
    assert capability.preserves_unmentioned_side is False
    assert matrix.certifies(ProfileCapability.PROTECTION) is True
    assert matrix.supports(ProfileCapability.PROTECTION) is False
    assert matrix.synthetic_trailing is False


async def test_protection_calls_never_report_a_false_absence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(
        monkeypatch, SWAP_MARKET, market_type=CcxtMarketType.SWAP, subtype="linear"
    )

    with pytest.raises(NotImplementedError, match="reading TP/SL"):
        await adapter.get_position_tpsl(BTC_USD_SWAP, "L1")

    with pytest.raises(NotImplementedError, match="modifying TP/SL"):
        await adapter.modify_position_tpsl(
            BTC_USD_SWAP,
            "L1",
            stop_loss=TpSlAttachment(trigger_price=Decimal("49000")),
        )


async def test_clear_requires_a_named_side_before_any_venue_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(
        monkeypatch, SWAP_MARKET, market_type=CcxtMarketType.SWAP, subtype="linear"
    )

    with pytest.raises(ValueError, match="at least one"):
        await adapter.clear_position_tpsl(BTC_USD_SWAP, "L1")

    with pytest.raises(NotImplementedError, match="clearing TP/SL"):
        await adapter.clear_position_tpsl(BTC_USD_SWAP, "L1", take_profit=True)

    assert exchange.calls == []


async def test_spot_position_targeting_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(monkeypatch, SPOT_MARKET, market_type=CcxtMarketType.SPOT)

    assert await adapter.fetch_positions() == []

    assert exchange.calls == []
