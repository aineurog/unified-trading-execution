"""Default deny integration tests for CCXT profile selection.

Every denial must happen while the adapter is constructed, before a CCXT
factory is called and before any credential is handed to the vendor SDK.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import ccxt.async_support as ccxt_async
import pytest

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.errors import UnsupportedProfileError


class RecordingFactory:
    def __init__(self) -> None:
        self.instances: list[dict[str, Any]] = []

    def __call__(self, parameters: Mapping[str, Any]) -> object:
        self.instances.append(dict(parameters))
        return object()


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> RecordingFactory:
    recording = RecordingFactory()
    monkeypatch.setattr(ccxt_async, "kraken", recording)
    monkeypatch.setattr(ccxt_async, "bybit", recording)
    monkeypatch.setattr(ccxt_async, "binance", recording)
    return recording


def _profile(
    key: ExchangeProfileKey,
    status: CertificationStatus = CertificationStatus.MOCK_TESTED,
    *,
    account_modes: frozenset[str] = frozenset(),
    regions: frozenset[str] = frozenset(),
) -> ProfileCertification:
    return ProfileCertification(
        key=key,
        status=status,
        account_modes=account_modes,
        regions=regions,
    )


KRAKEN_SPOT = ExchangeProfileKey("kraken", CcxtMarketType.SPOT)


class TestDefaultDeny:
    def test_shipped_candidate_profile_is_denied(self, factory: RecordingFactory) -> None:
        with pytest.raises(UnsupportedProfileError, match="candidate"):
            CcxtAdapter(CcxtConfig("kraken"))
        assert factory.instances == []

    def test_unknown_exchange_is_denied(self, factory: RecordingFactory) -> None:
        config = CcxtConfig("coinbasepro", api_key="key-1", api_secret="secret-1")

        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            CcxtAdapter(config)

        assert factory.instances == []

    def test_unknown_market_type_is_denied(self, factory: RecordingFactory) -> None:
        config = CcxtConfig("kraken", market_type=CcxtMarketType.SWAP, subtype="linear")

        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            CcxtAdapter(config)

        assert factory.instances == []

    def test_unknown_environment_is_denied(self, factory: RecordingFactory) -> None:
        config = CcxtConfig("kraken", environment=CcxtEnvironment.SANDBOX)

        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            CcxtAdapter(config)

        assert factory.instances == []

    @pytest.mark.parametrize(
        "status",
        [
            CertificationStatus.CANDIDATE,
            CertificationStatus.SUSPENDED,
            CertificationStatus.STALE,
        ],
    )
    def test_denied_statuses_cannot_construct(
        self, factory: RecordingFactory, status: CertificationStatus
    ) -> None:
        registry = CcxtProfileRegistry((_profile(KRAKEN_SPOT, status),))

        with pytest.raises(UnsupportedProfileError, match=status.value):
            CcxtAdapter(CcxtConfig("kraken"), profile_registry=registry)

        assert factory.instances == []

    def test_invalid_exchange_id_is_rejected_at_config_time(
        self, factory: RecordingFactory
    ) -> None:
        with pytest.raises(ValueError, match="Invalid CCXT exchange id"):
            CcxtConfig("not an exchange")

        assert factory.instances == []


class TestConstraints:
    def test_account_mode_constraint_is_enforced(self, factory: RecordingFactory) -> None:
        registry = CcxtProfileRegistry(
            (_profile(KRAKEN_SPOT, account_modes=frozenset({"one_way"})),)
        )

        with pytest.raises(UnsupportedProfileError, match="account mode"):
            CcxtAdapter(
                CcxtConfig("kraken", account_mode="hedge"),
                profile_registry=registry,
            )

        assert factory.instances == []

    def test_permitted_account_mode_constructs(self, factory: RecordingFactory) -> None:
        registry = CcxtProfileRegistry(
            (_profile(KRAKEN_SPOT, account_modes=frozenset({"one_way"})),)
        )

        adapter = CcxtAdapter(
            CcxtConfig("kraken", account_mode="ONE_WAY"),
            profile_registry=registry,
        )

        assert adapter.profile.key == KRAKEN_SPOT
        assert factory.instances == []

    def test_region_constraint_is_enforced(self, factory: RecordingFactory) -> None:
        registry = CcxtProfileRegistry((_profile(KRAKEN_SPOT, regions=frozenset({"us"})),))

        with pytest.raises(UnsupportedProfileError, match="region"):
            CcxtAdapter(
                CcxtConfig("kraken", region="eu"),
                profile_registry=registry,
            )

        assert factory.instances == []

    def test_permitted_region_constructs(self, factory: RecordingFactory) -> None:
        registry = CcxtProfileRegistry((_profile(KRAKEN_SPOT, regions=frozenset({"us"})),))

        adapter = CcxtAdapter(
            CcxtConfig("kraken", region="US"),
            profile_registry=registry,
        )

        assert adapter.profile.key == KRAKEN_SPOT


class TestRegistryExclusions:
    @pytest.mark.parametrize(
        "key",
        [
            ExchangeProfileKey("binance", CcxtMarketType.SPOT),
            ExchangeProfileKey("binance", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("binance", CcxtMarketType.SWAP, "inverse"),
            ExchangeProfileKey("bybit", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("bybit", CcxtMarketType.SWAP, "inverse"),
            ExchangeProfileKey("hyperliquid", CcxtMarketType.SWAP),
        ],
    )
    def test_exact_native_overlap_is_rejected(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(ValueError, match="native adapter"):
            CcxtProfileRegistry((_profile(key, CertificationStatus.DOCS_REVIEWED),))

    @pytest.mark.parametrize(
        "key",
        [
            ExchangeProfileKey("oanda", CcxtMarketType.SPOT),
            ExchangeProfileKey("polymarket", CcxtMarketType.SPOT),
        ],
    )
    def test_excluded_venue_is_rejected(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(ValueError, match="excluded"):
            CcxtProfileRegistry((_profile(key, CertificationStatus.DOCS_REVIEWED),))

    def test_native_exclusion_is_exact_not_exchange_wide(self, factory: RecordingFactory) -> None:
        bybit_spot = ExchangeProfileKey("bybit", CcxtMarketType.SPOT)
        registry = CcxtProfileRegistry((_profile(bybit_spot),))

        adapter = CcxtAdapter(CcxtConfig("bybit"), profile_registry=registry)

        assert adapter.profile.key == bybit_spot
        assert factory.instances == []

    def test_duplicate_profiles_are_rejected(self) -> None:
        with pytest.raises(ValueError, match="Duplicate"):
            CcxtProfileRegistry((_profile(KRAKEN_SPOT), _profile(KRAKEN_SPOT)))

    def test_lookup_ignores_usability_while_resolve_denies(self) -> None:
        registry = CcxtProfileRegistry((_profile(KRAKEN_SPOT, CertificationStatus.CANDIDATE),))

        assert registry.lookup(KRAKEN_SPOT) is not None
        with pytest.raises(UnsupportedProfileError):
            registry.resolve(KRAKEN_SPOT)
