"""Fixture based tests for CCXT market and instrument mapping."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.markets import (
    CcxtPrecisionMode,
    coerce_precision_mode,
    instrument_from_market,
    parse_instrument_spec,
    resolve_market,
)
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.errors import (
    InvalidSymbolError,
    PlatformConnectionError,
    PlatformError,
    UnsupportedProfileError,
)
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument

EXPIRY_MILLISECONDS = int(datetime(2027, 3, 26, 16, 0, tzinfo=UTC).timestamp() * 1000)
EXPIRY_DATE = date(2027, 3, 26)

KRAKEN_SPOT = {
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
    "strike": None,
    "optionType": None,
    "precision": {"amount": 1e-08, "price": 0.1},
    "limits": {
        "leverage": {"min": 1.0, "max": 10.0},
        "amount": {"min": 6e-05, "max": None},
        "price": {"min": None, "max": None},
        "cost": {"min": 0.5, "max": None},
    },
}

LINEAR_SWAP = {
    "id": "BTCUSDT",
    "symbol": "BTC/USDT:USDT",
    "base": "BTC",
    "quote": "USDT",
    "settle": "USDT",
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
    "precision": {"amount": 0.001, "price": 0.1},
    "limits": {
        "leverage": {"min": 1.0, "max": 125.0},
        "amount": {"min": 0.001, "max": 100.0},
        "price": {"min": None, "max": None},
        "cost": {"min": 5.0, "max": None},
    },
}

INVERSE_SWAP = {
    "id": "BTCUSD",
    "symbol": "BTC/USD:BTC",
    "base": "BTC",
    "quote": "USD",
    "settle": "BTC",
    "type": "swap",
    "spot": False,
    "swap": True,
    "future": False,
    "active": True,
    "contract": True,
    "contractSize": 100,
    "linear": False,
    "inverse": True,
    "expiry": None,
    "precision": {"amount": 1, "price": 0.5},
    "limits": {
        "leverage": {"min": 1.0, "max": 50.0},
        "amount": {"min": 1, "max": 1000},
        "price": {"min": None, "max": None},
        "cost": {"min": 0, "max": None},
    },
}

DATED_FUTURE = {
    "id": "BTC-26MAR27",
    "symbol": "BTC/USD:BTC-270326",
    "base": "BTC",
    "quote": "USD",
    "settle": "BTC",
    "type": "future",
    "spot": False,
    "swap": False,
    "future": True,
    "active": True,
    "contract": True,
    "contractSize": 100,
    "linear": False,
    "inverse": True,
    "expiry": EXPIRY_MILLISECONDS,
    "precision": {"amount": 1, "price": 0.5},
    "limits": {
        "leverage": {"min": 1.0, "max": 50.0},
        "amount": {"min": 1, "max": 1000},
        "price": {"min": None, "max": None},
        "cost": {"min": 0, "max": None},
    },
}


def spot_market(**overrides: object) -> dict[str, object]:
    market: dict[str, object] = dict(KRAKEN_SPOT)
    market.update(overrides)
    return market


def market_map(*markets: dict[str, object]) -> dict[str, dict[str, object]]:
    return {str(market["symbol"]): market for market in markets}


def spot_instrument(**overrides: object) -> Instrument:
    fields: dict[str, Any] = {
        "symbol": "BTC",
        "asset_class": AssetClass.SPOT,
        "quote_currency": "USD",
    }
    fields.update(overrides)
    return Instrument(**fields)


class TestInstrumentFromMarket:
    def test_spot_market_maps_to_a_spot_instrument(self) -> None:
        instrument = instrument_from_market(KRAKEN_SPOT)

        assert instrument == Instrument(
            symbol="BTC",
            asset_class=AssetClass.SPOT,
            quote_currency="USD",
            platform_symbol="BTC/USD",
        )
        assert str(instrument) == "BTC/USD"

    def test_linear_swap_maps_to_a_perpetual_future(self) -> None:
        instrument = instrument_from_market(LINEAR_SWAP)

        assert instrument.asset_class is AssetClass.FUTURES
        assert instrument.symbol == "BTC"
        assert instrument.quote_currency == "USDT"
        assert instrument.currency == "USDT"
        assert instrument.expiry is None
        assert instrument.multiplier == 1
        assert instrument.platform_symbol == "BTC/USDT:USDT"

    def test_inverse_swap_maps_settlement_and_contract_size(self) -> None:
        instrument = instrument_from_market(INVERSE_SWAP)

        assert instrument.currency == "BTC"
        assert instrument.multiplier == 100
        assert instrument.expiry is None

    def test_dated_future_maps_expiry(self) -> None:
        instrument = instrument_from_market(DATED_FUTURE)

        assert instrument.expiry == EXPIRY_DATE
        assert instrument.multiplier == 100
        assert instrument.currency == "BTC"

    def test_option_market_is_rejected(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="option"):
            instrument_from_market(spot_market(type="option"))

    def test_fractional_contract_size_is_kept_exact(self) -> None:
        # Gate quotes BTC_USDT at 0.0001 base units per contract.
        market = dict(LINEAR_SWAP, contractSize=0.0001)

        instrument = instrument_from_market(market)

        assert instrument.multiplier == Decimal("0.0001")

    def test_unknown_market_type_is_rejected(self) -> None:
        with pytest.raises(InvalidSymbolError, match="market type"):
            instrument_from_market(spot_market(type="prediction"))

    def test_missing_base_is_rejected(self) -> None:
        market = spot_market()
        del market["base"]

        with pytest.raises(PlatformError, match="base"):
            instrument_from_market(market)


class TestResolveMarket:
    def test_resolves_spot_by_base_and_quote(self) -> None:
        market = resolve_market(
            spot_instrument(),
            market_map(KRAKEN_SPOT),
            market_type=CcxtMarketType.SPOT,
        )

        assert market["id"] == "XXBTZUSD"

    def test_platform_symbol_accepts_the_venue_id(self) -> None:
        market = resolve_market(
            spot_instrument(platform_symbol="XXBTZUSD"),
            market_map(KRAKEN_SPOT),
            market_type=CcxtMarketType.SPOT,
        )

        assert market["symbol"] == "BTC/USD"

    def test_platform_symbol_accepts_the_unified_symbol(self) -> None:
        market = resolve_market(
            spot_instrument(platform_symbol="BTC/USD"),
            market_map(KRAKEN_SPOT),
            market_type=CcxtMarketType.SPOT,
        )

        assert market["id"] == "XXBTZUSD"

    def test_ambiguous_spot_listings_require_a_platform_symbol(self) -> None:
        alias = spot_market(id="XBTUSD", symbol="XBT/USD")
        markets = market_map(KRAKEN_SPOT, alias)

        with pytest.raises(InvalidSymbolError, match="ambiguous"):
            resolve_market(spot_instrument(), markets, market_type=CcxtMarketType.SPOT)

        resolved = resolve_market(
            spot_instrument(platform_symbol="XBT/USD"),
            markets,
            market_type=CcxtMarketType.SPOT,
        )
        assert resolved["id"] == "XBTUSD"

    def test_inactive_market_is_not_resolved(self) -> None:
        with pytest.raises(InvalidSymbolError, match="No CCXT spot market"):
            resolve_market(
                spot_instrument(),
                market_map(spot_market(active=False)),
                market_type=CcxtMarketType.SPOT,
            )

    def test_unknown_pair_is_rejected(self) -> None:
        with pytest.raises(InvalidSymbolError, match="No CCXT spot market"):
            resolve_market(
                spot_instrument(symbol="ETH"),
                market_map(KRAKEN_SPOT),
                market_type=CcxtMarketType.SPOT,
            )

    def test_wrong_asset_class_is_rejected(self) -> None:
        futures_instrument = Instrument(
            symbol="BTC",
            asset_class=AssetClass.FUTURES,
            quote_currency="USDT",
            currency="USDT",
            multiplier=1,
        )

        with pytest.raises(InvalidSymbolError, match="asset class"):
            resolve_market(
                futures_instrument,
                market_map(KRAKEN_SPOT),
                market_type=CcxtMarketType.SPOT,
            )

    def test_linear_subtype_selects_only_linear_markets(self) -> None:
        instrument = Instrument(
            symbol="BTC",
            asset_class=AssetClass.FUTURES,
            quote_currency="USDT",
            currency="USDT",
            multiplier=1,
        )

        market = resolve_market(
            instrument,
            market_map(LINEAR_SWAP),
            market_type=CcxtMarketType.SWAP,
            subtype="linear",
        )
        assert market["symbol"] == "BTC/USDT:USDT"

        with pytest.raises(InvalidSymbolError):
            resolve_market(
                instrument,
                market_map(LINEAR_SWAP),
                market_type=CcxtMarketType.SWAP,
                subtype="inverse",
            )

    def test_inverse_subtype_selects_inverse_markets(self) -> None:
        instrument = Instrument(
            symbol="BTC",
            asset_class=AssetClass.FUTURES,
            quote_currency="USD",
            currency="BTC",
            multiplier=100,
        )

        market = resolve_market(
            instrument,
            market_map(INVERSE_SWAP),
            market_type=CcxtMarketType.SWAP,
            subtype="inverse",
        )
        assert market["symbol"] == "BTC/USD:BTC"

    def test_settlement_currency_must_match(self) -> None:
        instrument = Instrument(
            symbol="BTC",
            asset_class=AssetClass.FUTURES,
            quote_currency="USDT",
            currency="EUR",
            multiplier=1,
        )

        with pytest.raises(InvalidSymbolError):
            resolve_market(
                instrument,
                market_map(LINEAR_SWAP),
                market_type=CcxtMarketType.SWAP,
            )

    def test_contract_size_must_match(self) -> None:
        instrument = Instrument(
            symbol="BTC",
            asset_class=AssetClass.FUTURES,
            quote_currency="USD",
            currency="BTC",
            multiplier=10,
        )

        with pytest.raises(InvalidSymbolError):
            resolve_market(
                instrument,
                market_map(INVERSE_SWAP),
                market_type=CcxtMarketType.SWAP,
            )

    def test_fractional_contract_size_resolves_exactly(self) -> None:
        market = dict(LINEAR_SWAP, contractSize=0.0001)
        instrument = Instrument(
            symbol="BTC",
            asset_class=AssetClass.FUTURES,
            quote_currency="USDT",
            currency="USDT",
            multiplier=Decimal("0.0001"),
        )

        resolved = resolve_market(
            instrument,
            market_map(market),
            market_type=CcxtMarketType.SWAP,
        )
        assert resolved["symbol"] == "BTC/USDT:USDT"

    def test_dated_future_expiry_must_match(self) -> None:
        instrument = Instrument(
            symbol="BTC",
            asset_class=AssetClass.FUTURES,
            quote_currency="USD",
            currency="BTC",
            expiry=date(2027, 6, 25),
            multiplier=100,
        )

        with pytest.raises(InvalidSymbolError):
            resolve_market(
                instrument,
                market_map(DATED_FUTURE),
                market_type=CcxtMarketType.FUTURE,
            )

    def test_spot_profile_rejects_a_subtype(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="subtype"):
            resolve_market(
                spot_instrument(),
                market_map(KRAKEN_SPOT),
                market_type=CcxtMarketType.SPOT,
                subtype="linear",
            )

    def test_unknown_futures_subtype_is_rejected(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="subtype"):
            resolve_market(
                spot_instrument(),
                market_map(KRAKEN_SPOT),
                market_type=CcxtMarketType.SWAP,
                subtype="quanto",
            )

    def test_option_profile_is_rejected(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="option"):
            resolve_market(
                spot_instrument(),
                market_map(KRAKEN_SPOT),
                market_type=CcxtMarketType.OPTION,
            )

    def test_malformed_market_entry_is_rejected(self) -> None:
        with pytest.raises(PlatformError, match="mapping"):
            resolve_market(
                spot_instrument(),
                {"bad": object()},  # type: ignore[dict-item]
                market_type=CcxtMarketType.SPOT,
            )


class TestInstrumentSpec:
    def test_kraken_spot_rules_are_mapped_exactly(self) -> None:
        spec = parse_instrument_spec(
            KRAKEN_SPOT,
            precision_mode=CcxtPrecisionMode.TICK_SIZE,
            market_type=CcxtMarketType.SPOT,
        )

        assert spec.tick_size == Decimal("0.1")
        assert spec.lot_size == Decimal("0.00000001")
        assert spec.min_qty == Decimal("0.00006")
        assert spec.max_qty == Decimal("Infinity")
        assert spec.min_notional == Decimal("0.5")
        assert spec.price_precision == 1
        assert spec.qty_precision == 8
        assert spec.max_leverage is None
        assert spec.min_stop_distance is None

    def test_float_values_are_converted_through_their_decimal_string(self) -> None:
        market = spot_market(precision={"amount": 1e-08, "price": 0.30000000000000004})

        spec = parse_instrument_spec(
            market,
            precision_mode=CcxtPrecisionMode.TICK_SIZE,
            market_type=CcxtMarketType.SPOT,
        )

        assert spec.tick_size == Decimal("0.30000000000000004")

    def test_decimal_place_precision_is_converted_to_a_step(self) -> None:
        market = spot_market(precision={"amount": 6, "price": 2})

        spec = parse_instrument_spec(
            market,
            precision_mode=CcxtPrecisionMode.DECIMAL_PLACES,
            market_type=CcxtMarketType.SPOT,
        )

        assert spec.tick_size == Decimal("0.01")
        assert spec.lot_size == Decimal("0.000001")
        assert spec.price_precision == 2
        assert spec.qty_precision == 6

    def test_significant_digit_precision_is_rejected(self) -> None:
        with pytest.raises(PlatformError, match="significant digit"):
            parse_instrument_spec(
                KRAKEN_SPOT,
                precision_mode=CcxtPrecisionMode.SIGNIFICANT_DIGITS,
                market_type=CcxtMarketType.SPOT,
            )

    def test_unknown_precision_mode_is_rejected(self) -> None:
        with pytest.raises(PlatformError, match="unknown precisionMode"):
            parse_instrument_spec(
                KRAKEN_SPOT,
                precision_mode=99,
                market_type=CcxtMarketType.SPOT,
            )

    def test_boolean_precision_mode_is_rejected(self) -> None:
        with pytest.raises(PlatformError, match="invalid precisionMode"):
            parse_instrument_spec(
                KRAKEN_SPOT,
                precision_mode=True,
                market_type=CcxtMarketType.SPOT,
            )

    def test_missing_precision_is_rejected(self) -> None:
        market = spot_market()
        del market["precision"]

        with pytest.raises(PlatformError, match="precision"):
            parse_instrument_spec(
                market,
                precision_mode=CcxtPrecisionMode.TICK_SIZE,
                market_type=CcxtMarketType.SPOT,
            )

    def test_non_positive_tick_is_rejected(self) -> None:
        market = spot_market(precision={"amount": 1e-08, "price": 0})

        with pytest.raises(PlatformError, match="positive"):
            parse_instrument_spec(
                market,
                precision_mode=CcxtPrecisionMode.TICK_SIZE,
                market_type=CcxtMarketType.SPOT,
            )

    def test_missing_limits_become_zero_and_unbounded(self) -> None:
        market = spot_market(limits={})

        spec = parse_instrument_spec(
            market,
            precision_mode=CcxtPrecisionMode.TICK_SIZE,
            market_type=CcxtMarketType.SPOT,
        )

        assert spec.min_qty == 0
        assert spec.max_qty == Decimal("Infinity")
        assert spec.min_notional == 0

    def test_inverted_amount_limits_are_rejected(self) -> None:
        market = spot_market(limits={"amount": {"min": 10, "max": 1}})

        with pytest.raises(PlatformError, match=r"amount\.min"):
            parse_instrument_spec(
                market,
                precision_mode=CcxtPrecisionMode.TICK_SIZE,
                market_type=CcxtMarketType.SPOT,
            )

    def test_futures_max_leverage_is_mapped(self) -> None:
        spec = parse_instrument_spec(
            LINEAR_SWAP,
            precision_mode=CcxtPrecisionMode.TICK_SIZE,
            market_type=CcxtMarketType.SWAP,
        )

        assert spec.max_leverage == Decimal("125.0")
        assert spec.min_qty == Decimal("0.001")
        assert spec.max_qty == Decimal("100.0")
        assert spec.min_notional == Decimal("5.0")

    def test_invalid_limits_shape_is_rejected(self) -> None:
        market = spot_market(limits="none")

        with pytest.raises(PlatformError, match="limits"):
            parse_instrument_spec(
                market,
                precision_mode=CcxtPrecisionMode.TICK_SIZE,
                market_type=CcxtMarketType.SPOT,
            )

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            (2, CcxtPrecisionMode.DECIMAL_PLACES),
            (3, CcxtPrecisionMode.SIGNIFICANT_DIGITS),
            (4, CcxtPrecisionMode.TICK_SIZE),
        ],
    )
    def test_precision_mode_coercion(self, value: int, expected: CcxtPrecisionMode) -> None:
        assert coerce_precision_mode(value) is expected


class FakeClient:
    urls: ClassVar[dict[str, object]] = {"api": "https://api.example"}
    precisionMode = CcxtPrecisionMode.TICK_SIZE
    rateLimit = 1000

    def __init__(self, markets: dict[str, dict[str, object]]) -> None:
        self.markets = markets
        self.closed = False

    async def load_markets(self) -> None:
        pass

    async def close(self) -> None:
        self.closed = True


KRAKEN_REGISTRY = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=ExchangeProfileKey("kraken", CcxtMarketType.SPOT),
            status=CertificationStatus.MOCK_TESTED,
        ),
    )
)


@pytest.fixture
def connected_adapter(monkeypatch: pytest.MonkeyPatch) -> CcxtAdapter:
    clients: list[FakeClient] = []

    def factory(_parameters: object) -> FakeClient:
        client = FakeClient(market_map(KRAKEN_SPOT))
        clients.append(client)
        return client

    monkeypatch.setattr(ccxt_async, "kraken", factory)
    adapter = CcxtAdapter(CcxtConfig("kraken"), profile_registry=KRAKEN_REGISTRY)
    return adapter


class TestAdapterInstrumentSpec:
    async def test_fetch_requires_a_connection(self, connected_adapter: CcxtAdapter) -> None:
        with pytest.raises(PlatformConnectionError, match="not connected"):
            await connected_adapter.fetch_instrument_spec(spot_instrument())

    async def test_fetch_maps_and_caches_the_spec(self, connected_adapter: CcxtAdapter) -> None:
        await connected_adapter.connect()

        first = await connected_adapter.fetch_instrument_spec(spot_instrument())
        second = await connected_adapter.fetch_instrument_spec(spot_instrument())

        assert first is second
        assert first.tick_size == Decimal("0.1")

    async def test_disconnect_clears_the_spec_cache(self, connected_adapter: CcxtAdapter) -> None:
        await connected_adapter.connect()
        first = await connected_adapter.fetch_instrument_spec(spot_instrument())
        await connected_adapter.disconnect()
        await connected_adapter.connect()

        second = await connected_adapter.fetch_instrument_spec(spot_instrument())

        assert first is not second
        assert first == second

    async def test_unknown_instrument_is_rejected(self, connected_adapter: CcxtAdapter) -> None:
        await connected_adapter.connect()

        with pytest.raises(InvalidSymbolError):
            await connected_adapter.fetch_instrument_spec(spot_instrument(symbol="ETH"))

    async def test_profile_product_is_enforced(self, connected_adapter: CcxtAdapter) -> None:
        await connected_adapter.connect()
        futures_instrument = Instrument(
            symbol="BTC",
            asset_class=AssetClass.FUTURES,
            quote_currency="USDT",
            currency="USDT",
            multiplier=1,
        )

        with pytest.raises(InvalidSymbolError):
            await connected_adapter.fetch_instrument_spec(futures_instrument)
