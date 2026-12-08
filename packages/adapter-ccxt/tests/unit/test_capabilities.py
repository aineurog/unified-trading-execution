"""Capability matrix tests for certified, denied, and stale CCXT profiles."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest

from unified_trading_execution.adapter import (
    MarketDataCapability,
    PositionProtectionCapability,
    TrailingCapability,
)
from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.capabilities import (
    build_capability_matrix,
    capability_matrix_rows,
)
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.trailing.types import (
    TrailingActivation,
    TrailingBasis,
    TrailingOffsetType,
)
from unified_trading_execution.types.enums import AssetClass, OrderType
from unified_trading_execution.types.instrument import Instrument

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

BASE_CAPABILITIES = frozenset(
    {
        ProfileCapability.ORDER_TYPES,
        ProfileCapability.CLIENT_ORDER_ID,
        ProfileCapability.MARKET_DATA,
        ProfileCapability.RECONCILIATION,
    }
)

FULL_PROTECTION = PositionProtectionCapability(
    supported=True,
    can_set_stop=True,
    can_set_take_profit=True,
    can_clear_stop=True,
    can_clear_take_profit=True,
    preserves_unmentioned_side=True,
    trigger_bases=frozenset({TrailingBasis.LAST}),
    min_reprice_interval_seconds=0.0,
    reprice_gap=False,
)

FULL_NATIVE = TrailingCapability(
    supported=True,
    offset_types=frozenset({TrailingOffsetType.PRICE}),
    bases=frozenset({TrailingBasis.LAST}),
    activations=frozenset({TrailingActivation.IMMEDIATE}),
    supports_step=False,
    supports_initial_stop=True,
    supports_take_profit=True,
    position_scoped=True,
    min_reprice_interval_seconds=0.0,
)

TICKER = MarketDataCapability(
    ticker_bases=frozenset({TrailingBasis.LAST}),
    min_ticker_interval_seconds=1.0,
    candle_timeframes=frozenset(),
    streaming_ticker=False,
)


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
        self.timeframes: dict[str, object] | None = {"1m": "1m", "1h": "1h"}

    async def load_markets(self) -> None:
        pass

    async def close(self) -> None:
        pass


def install(monkeypatch: pytest.MonkeyPatch, market: dict[str, Any]) -> None:
    def factory(parameters: dict[str, Any]) -> FakeExchange:
        return FakeExchange(parameters, market)

    monkeypatch.setattr(ccxt_async, "kraken", factory)


def registry(
    market_type: CcxtMarketType,
    *,
    capabilities: frozenset[ProfileCapability] = BASE_CAPABILITIES,
    status: CertificationStatus = CertificationStatus.MOCK_TESTED,
    subtype: str | None = None,
) -> CcxtProfileRegistry:
    key = ExchangeProfileKey("kraken", market_type, subtype)
    return CcxtProfileRegistry(
        (ProfileCertification(key=key, status=status, capabilities=capabilities),)
    )


async def connected(
    monkeypatch: pytest.MonkeyPatch,
    *,
    market: dict[str, Any],
    market_type: CcxtMarketType = CcxtMarketType.SPOT,
    subtype: str | None = None,
    capabilities: frozenset[ProfileCapability] = BASE_CAPABILITIES,
    status: CertificationStatus = CertificationStatus.MOCK_TESTED,
) -> CcxtAdapter:
    install(monkeypatch, market)
    adapter = CcxtAdapter(
        CcxtConfig("kraken", market_type=market_type, subtype=subtype),
        profile_registry=registry(
            market_type, capabilities=capabilities, status=status, subtype=subtype
        ),
    )
    await adapter.connect()
    return adapter


async def test_spot_matrix_enables_certified_runtime_features(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = await connected(monkeypatch, market=SPOT_MARKET)

    matrix = adapter.capability_matrix(BTC_USD_SPOT)

    assert matrix.profile_key == ExchangeProfileKey("kraken", CcxtMarketType.SPOT)
    assert matrix.certification_status is CertificationStatus.MOCK_TESTED
    assert matrix.usable is True
    assert matrix.supports(ProfileCapability.ORDER_TYPES)
    assert matrix.supports(ProfileCapability.CLIENT_ORDER_ID)
    assert matrix.supports(ProfileCapability.RECONCILIATION)
    assert matrix.supports(ProfileCapability.MARKET_DATA)
    assert matrix.order_types == adapter.supported_order_types()
    assert matrix.order_types == frozenset(
        {OrderType.MARKET, OrderType.LIMIT, OrderType.STOP, OrderType.STOP_LIMIT}
    )
    assert matrix.market_data == adapter.market_data_capability(BTC_USD_SPOT)
    assert matrix.market_data.candle_timeframes


async def test_spot_matrix_has_no_position_features(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = await connected(
        monkeypatch,
        market=SPOT_MARKET,
        capabilities=BASE_CAPABILITIES
        | frozenset(
            {
                ProfileCapability.POSITION_IDENTITY,
                ProfileCapability.PROTECTION,
                ProfileCapability.TRAILING,
            }
        ),
    )

    matrix = adapter.capability_matrix(BTC_USD_SPOT)

    assert matrix.has_position_legs is False
    assert matrix.supports(ProfileCapability.POSITION_IDENTITY) is False
    assert matrix.supports(ProfileCapability.PROTECTION) is False
    assert matrix.supports(ProfileCapability.TRAILING) is False
    assert matrix.synthetic_trailing is False
    assert matrix.native_trailing.supported is False
    assert matrix.position_protection == adapter.position_protection_capability(BTC_USD_SPOT)


async def test_derivative_matrix_keeps_unproven_protection_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    capabilities = BASE_CAPABILITIES | frozenset(
        {
            ProfileCapability.POSITION_IDENTITY,
            ProfileCapability.PROTECTION,
            ProfileCapability.TRAILING,
        }
    )
    adapter = await connected(
        monkeypatch,
        market=SWAP_MARKET,
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        capabilities=capabilities,
    )

    matrix = adapter.capability_matrix(BTC_USD_SWAP)

    assert matrix.has_position_legs is True
    assert matrix.supports(ProfileCapability.POSITION_IDENTITY)
    assert matrix.supports(ProfileCapability.PROTECTION) is False
    assert matrix.supports(ProfileCapability.TRAILING) is False
    assert matrix.position_protection.supported is False
    assert matrix.native_trailing.supported is False
    assert matrix.synthetic_trailing is False


async def test_uncertified_runtime_detail_does_not_enable_a_feature(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = await connected(
        monkeypatch,
        market=SPOT_MARKET,
        capabilities=frozenset({ProfileCapability.ORDER_TYPES}),
    )

    matrix = adapter.capability_matrix(BTC_USD_SPOT)

    assert matrix.market_data.ticker_bases
    assert matrix.supports(ProfileCapability.MARKET_DATA) is False
    assert ProfileCapability.MARKET_DATA in matrix.denied


def test_denied_profile_enables_nothing() -> None:
    profile = ProfileCertification(
        key=ExchangeProfileKey("kraken", CcxtMarketType.SPOT),
        status=CertificationStatus.CANDIDATE,
        capabilities=frozenset(ProfileCapability),
    )

    matrix = build_capability_matrix(
        profile,
        order_types=frozenset({OrderType.MARKET}),
        market_data=TICKER,
        position_protection=FULL_PROTECTION,
        native_trailing=FULL_NATIVE,
        private_streams=True,
    )

    assert matrix.usable is False
    assert matrix.recorded == frozenset(ProfileCapability)
    assert matrix.enabled == frozenset()
    assert matrix.denied == frozenset(ProfileCapability)


def test_stale_profile_enables_nothing() -> None:
    profile = ProfileCertification(
        key=ExchangeProfileKey("kraken", CcxtMarketType.SWAP, "linear"),
        status=CertificationStatus.STALE,
        capabilities=frozenset(ProfileCapability),
    )

    matrix = build_capability_matrix(profile)

    assert matrix.usable is False
    assert matrix.enabled == frozenset()


def test_synthetic_trailing_needs_protection_and_ticker() -> None:
    profile = ProfileCertification(
        key=ExchangeProfileKey("kraken", CcxtMarketType.SWAP, "linear"),
        status=CertificationStatus.MOCK_TESTED,
        capabilities=frozenset({ProfileCapability.PROTECTION, ProfileCapability.TRAILING}),
    )

    ready = build_capability_matrix(
        profile,
        market_data=TICKER,
        position_protection=FULL_PROTECTION,
    )
    assert ready.synthetic_trailing is True
    assert ready.supports(ProfileCapability.TRAILING)
    assert ready.native_trailing.supported is False

    no_ticker = build_capability_matrix(
        profile,
        position_protection=FULL_PROTECTION,
    )
    assert no_ticker.synthetic_trailing is False
    assert no_ticker.supports(ProfileCapability.TRAILING) is False

    no_merge = build_capability_matrix(
        profile,
        market_data=TICKER,
        position_protection=replace(FULL_PROTECTION, preserves_unmentioned_side=False),
    )
    assert no_merge.synthetic_trailing is False


def test_native_trailing_needs_certification_and_implementation() -> None:
    certified = ProfileCertification(
        key=ExchangeProfileKey("kraken", CcxtMarketType.SWAP, "linear"),
        status=CertificationStatus.MOCK_TESTED,
        capabilities=frozenset({ProfileCapability.TRAILING}),
    )
    uncertified = replace(certified, capabilities=frozenset())

    supported = build_capability_matrix(certified, native_trailing=FULL_NATIVE)
    assert supported.native_trailing.supported is True
    assert supported.supports(ProfileCapability.TRAILING)

    hidden = build_capability_matrix(uncertified, native_trailing=FULL_NATIVE)
    assert hidden.native_trailing.supported is True
    assert hidden.supports(ProfileCapability.TRAILING) is False


def test_matrix_rows_are_deterministic_and_render_denials() -> None:
    profile = ProfileCertification(
        key=ExchangeProfileKey("kraken", CcxtMarketType.SPOT),
        status=CertificationStatus.MOCK_TESTED,
        capabilities=BASE_CAPABILITIES,
    )
    matrix = build_capability_matrix(
        profile,
        order_types=frozenset({OrderType.MARKET, OrderType.LIMIT}),
        market_data=TICKER,
    )

    first = capability_matrix_rows([matrix])
    second = capability_matrix_rows([matrix])

    assert first == second
    assert first[0]["order_types"] == "LIMIT,MARKET"
    assert first[0]["client_order_id"] == "yes"
    assert first[0]["reconciliation"] == "yes"
    assert first[0]["position_protection"] == "no"
    assert first[0]["native_trailing"] == "no"
    assert first[0]["synthetic_trailing"] == "no"
    assert first[0]["private_streams"] == "no"
    assert first[0]["ticker_bases"] == "last"


async def test_disconnected_adapter_reports_no_market_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    install(monkeypatch, SPOT_MARKET)
    adapter = CcxtAdapter(
        CcxtConfig("kraken", market_type=CcxtMarketType.SPOT),
        profile_registry=registry(CcxtMarketType.SPOT),
    )

    matrix = adapter.capability_matrix(BTC_USD_SPOT)

    assert matrix.market_data == MarketDataCapability(
        ticker_bases=frozenset(),
        min_ticker_interval_seconds=0.0,
        candle_timeframes=frozenset(),
        streaming_ticker=False,
    )
    assert matrix.supports(ProfileCapability.MARKET_DATA) is False
