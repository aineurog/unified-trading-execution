"""Reviewed CCXT profile registry tests."""

from __future__ import annotations

import pytest

from unified_trading_execution.ccxt.profiles import (
    DEFAULT_PROFILE_REGISTRY,
    EXCLUDED_EXCHANGE_IDS,
    NATIVE_COVERED_PROFILES,
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
    resolve_profile,
)
from unified_trading_execution.errors import UnsupportedProfileError


def _kraken_spot(**kwargs: object) -> ExchangeProfileKey:
    return ExchangeProfileKey("kraken", CcxtMarketType.SPOT, **kwargs)  # type: ignore[arg-type]


def _profile(
    key: ExchangeProfileKey,
    *,
    status: CertificationStatus = CertificationStatus.MOCK_TESTED,
    **kwargs: object,
) -> ProfileCertification:
    return ProfileCertification(key=key, status=status, **kwargs)  # type: ignore[arg-type]


def _registry(*profiles: ProfileCertification) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(profiles)


def _okx_demo_linear() -> ExchangeProfileKey:
    return ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)


def _bitget_demo_linear() -> ExchangeProfileKey:
    return ExchangeProfileKey("bitget", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)


def _gate_sandbox_linear() -> ExchangeProfileKey:
    return ExchangeProfileKey("gate", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)


def _bingx_demo_linear() -> ExchangeProfileKey:
    return ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)


def _derive_sandbox_linear() -> ExchangeProfileKey:
    return ExchangeProfileKey("derive", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)


def _deribit_sandbox_linear() -> ExchangeProfileKey:
    return ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX)


class TestShippedAllowlist:
    def test_default_registry_lists_the_reviewed_profiles(self) -> None:
        assert len(DEFAULT_PROFILE_REGISTRY.profiles) == 6

        kraken = DEFAULT_PROFILE_REGISTRY.lookup(_kraken_spot())
        assert kraken is not None
        assert kraken.status is CertificationStatus.CANDIDATE
        assert kraken.is_usable is False

        okx = DEFAULT_PROFILE_REGISTRY.lookup(_okx_demo_linear())
        assert okx is not None
        assert okx.status is CertificationStatus.CERTIFIED
        assert okx.is_usable is True
        assert okx.certifies(ProfileCapability.ORDER_TYPES)
        assert okx.certifies(ProfileCapability.CLIENT_ORDER_ID)
        assert okx.certifies(ProfileCapability.POSITION_IDENTITY)
        assert okx.certifies(ProfileCapability.RECONCILIATION)
        assert okx.certifies(ProfileCapability.MARKET_DATA)
        assert okx.certifies(ProfileCapability.PROTECTION)
        assert okx.certifies(ProfileCapability.TRAILING)
        assert okx.certifies(ProfileCapability.STREAMS)
        assert okx.account_modes == frozenset({"net"})

        gate = DEFAULT_PROFILE_REGISTRY.lookup(_gate_sandbox_linear())
        assert gate is not None
        assert gate.status is CertificationStatus.SANDBOX_VALIDATED
        assert gate.is_usable is True
        assert gate.certifies(ProfileCapability.ORDER_TYPES)
        assert gate.certifies(ProfileCapability.CLIENT_ORDER_ID)
        assert gate.certifies(ProfileCapability.POSITION_IDENTITY)
        assert gate.certifies(ProfileCapability.RECONCILIATION)
        assert gate.certifies(ProfileCapability.MARKET_DATA)
        assert gate.certifies(ProfileCapability.PROTECTION)
        assert gate.certifies(ProfileCapability.TRAILING)
        assert gate.certifies(ProfileCapability.STREAMS)
        assert gate.account_modes == frozenset({"net"})

        bingx = DEFAULT_PROFILE_REGISTRY.lookup(_bingx_demo_linear())
        assert bingx is not None
        assert bingx.status is CertificationStatus.CERTIFIED
        assert bingx.is_usable is True
        assert bingx.certifies(ProfileCapability.ORDER_TYPES)
        assert bingx.certifies(ProfileCapability.CLIENT_ORDER_ID)
        assert bingx.certifies(ProfileCapability.POSITION_IDENTITY)
        assert bingx.certifies(ProfileCapability.RECONCILIATION)
        assert bingx.certifies(ProfileCapability.MARKET_DATA)
        assert bingx.certifies(ProfileCapability.PROTECTION)
        assert bingx.certifies(ProfileCapability.TRAILING)
        assert bingx.certifies(ProfileCapability.STREAMS)
        assert bingx.account_modes == frozenset({"net"})

        derive = DEFAULT_PROFILE_REGISTRY.lookup(_derive_sandbox_linear())
        assert derive is not None
        assert derive.status is CertificationStatus.CERTIFIED
        assert derive.is_usable is True
        assert derive.certifies(ProfileCapability.ORDER_TYPES)
        assert derive.certifies(ProfileCapability.CLIENT_ORDER_ID)
        assert derive.certifies(ProfileCapability.POSITION_IDENTITY)
        assert derive.certifies(ProfileCapability.RECONCILIATION)
        assert derive.certifies(ProfileCapability.MARKET_DATA)
        assert derive.certifies(ProfileCapability.PROTECTION)
        assert derive.certifies(ProfileCapability.TRAILING)
        assert derive.certifies(ProfileCapability.STREAMS)
        assert derive.account_modes == frozenset({"net"})

        deribit = DEFAULT_PROFILE_REGISTRY.lookup(_deribit_sandbox_linear())
        assert deribit is not None
        assert deribit.status is CertificationStatus.CERTIFIED
        assert deribit.is_usable is True
        assert deribit.certifies(ProfileCapability.ORDER_TYPES)
        assert deribit.certifies(ProfileCapability.CLIENT_ORDER_ID)
        assert deribit.certifies(ProfileCapability.POSITION_IDENTITY)
        assert deribit.certifies(ProfileCapability.RECONCILIATION)
        assert deribit.certifies(ProfileCapability.MARKET_DATA)
        assert deribit.certifies(ProfileCapability.PROTECTION)
        assert deribit.certifies(ProfileCapability.TRAILING)
        assert deribit.certifies(ProfileCapability.STREAMS)
        assert deribit.account_modes == frozenset({"net"})

    def test_bitget_demo_linear_is_held_until_its_record_exists(self) -> None:
        assert DEFAULT_PROFILE_REGISTRY.lookup(_bitget_demo_linear()) is None
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            resolve_profile(_bitget_demo_linear())

    def test_candidate_profile_is_denied(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="candidate"):
            resolve_profile(_kraken_spot())

    def test_okx_demo_linear_profile_resolves(self) -> None:
        profile = resolve_profile(_okx_demo_linear(), account_mode="net")
        assert profile.status is CertificationStatus.CERTIFIED

    def test_okx_profile_denies_a_hedge_account(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="does not permit"):
            resolve_profile(_okx_demo_linear(), account_mode="hedge")

    def test_gate_sandbox_linear_profile_resolves(self) -> None:
        profile = resolve_profile(_gate_sandbox_linear(), account_mode="net")
        assert profile.status is CertificationStatus.SANDBOX_VALIDATED

    def test_gate_profile_denies_a_hedge_account(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="does not permit"):
            resolve_profile(_gate_sandbox_linear(), account_mode="hedge")

    def test_bingx_demo_linear_profile_resolves(self) -> None:
        profile = resolve_profile(_bingx_demo_linear(), account_mode="net")
        assert profile.status is CertificationStatus.CERTIFIED

    def test_bingx_profile_denies_a_hedge_account(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="does not permit"):
            resolve_profile(_bingx_demo_linear(), account_mode="hedge")

    def test_derive_sandbox_linear_profile_resolves(self) -> None:
        profile = resolve_profile(_derive_sandbox_linear(), account_mode="net")
        assert profile.status is CertificationStatus.CERTIFIED

    def test_derive_profile_denies_a_hedge_account(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="does not permit"):
            resolve_profile(_derive_sandbox_linear(), account_mode="hedge")

    def test_deribit_sandbox_linear_profile_resolves(self) -> None:
        profile = resolve_profile(_deribit_sandbox_linear(), account_mode="net")
        assert profile.status is CertificationStatus.CERTIFIED

    def test_deribit_profile_denies_a_hedge_account(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="does not permit"):
            resolve_profile(_deribit_sandbox_linear(), account_mode="hedge")

    @pytest.mark.parametrize(
        "key",
        [
            ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO),
            ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "linear", CcxtEnvironment.LIVE),
            ExchangeProfileKey("deribit", CcxtMarketType.SPOT, environment=CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "inverse", CcxtEnvironment.SANDBOX),
        ],
    )
    def test_unreviewed_deribit_profiles_are_denied(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            resolve_profile(key)

    @pytest.mark.parametrize(
        "key",
        [
            ExchangeProfileKey("derive", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("derive", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO),
            ExchangeProfileKey("derive", CcxtMarketType.SWAP, "linear", CcxtEnvironment.LIVE),
            ExchangeProfileKey("derive", CcxtMarketType.SPOT, environment=CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("derive", CcxtMarketType.SWAP, "inverse", CcxtEnvironment.SANDBOX),
        ],
    )
    def test_unreviewed_derive_profiles_are_denied(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            resolve_profile(key)

    @pytest.mark.parametrize(
        "key",
        [
            ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.LIVE),
            ExchangeProfileKey("bingx", CcxtMarketType.SPOT, environment=CcxtEnvironment.DEMO),
            ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "inverse", CcxtEnvironment.DEMO),
        ],
    )
    def test_unreviewed_bingx_profiles_are_denied(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            resolve_profile(key)

    @pytest.mark.parametrize(
        "key",
        [
            ExchangeProfileKey("gate", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("gate", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO),
            ExchangeProfileKey("gate", CcxtMarketType.SWAP, "linear", CcxtEnvironment.LIVE),
            ExchangeProfileKey("gate", CcxtMarketType.SPOT, environment=CcxtEnvironment.SANDBOX),
        ],
    )
    def test_unreviewed_gate_profiles_are_denied(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            resolve_profile(key)

    @pytest.mark.parametrize(
        "key",
        [
            ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("okx", CcxtMarketType.SWAP, "inverse", CcxtEnvironment.DEMO),
            ExchangeProfileKey("okx", CcxtMarketType.SPOT, environment=CcxtEnvironment.DEMO),
        ],
    )
    def test_unreviewed_okx_profiles_are_denied(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            resolve_profile(key)


class TestCatalogScreening:
    def test_unknown_exchange_is_denied(self) -> None:
        key = ExchangeProfileKey("notanexchange", CcxtMarketType.SPOT)
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            resolve_profile(key)

    @pytest.mark.parametrize(
        "key",
        [
            ExchangeProfileKey("kraken", CcxtMarketType.FUTURE),
            ExchangeProfileKey("kraken", CcxtMarketType.SPOT, "margin"),
            ExchangeProfileKey("kraken", CcxtMarketType.SPOT, environment=CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("kraken", CcxtMarketType.SPOT, environment=CcxtEnvironment.DEMO),
        ],
    )
    def test_unlisted_market_or_environment_is_denied(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            resolve_profile(key)

    @pytest.mark.parametrize("exchange_id", sorted(EXCLUDED_EXCHANGE_IDS))
    def test_excluded_venues_cannot_be_registered(self, exchange_id: str) -> None:
        key = ExchangeProfileKey(exchange_id, CcxtMarketType.SPOT)
        with pytest.raises(ValueError, match="excluded"):
            _registry(_profile(key, status=CertificationStatus.CERTIFIED))

    def test_prediction_market_is_present_in_the_ccxt_catalog(self) -> None:
        import ccxt

        assert "polymarket" in ccxt.exchanges

    @pytest.mark.parametrize(
        "key", sorted(NATIVE_COVERED_PROFILES, key=lambda k: (k.exchange_id, k.subtype or ""))
    )
    def test_exact_native_overlap_cannot_be_registered(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(ValueError, match="native adapter"):
            _registry(_profile(key, status=CertificationStatus.CERTIFIED))


class TestCertificationLifecycle:
    @pytest.mark.parametrize(
        "status",
        [
            CertificationStatus.DOCS_REVIEWED,
            CertificationStatus.MOCK_TESTED,
            CertificationStatus.SANDBOX_VALIDATED,
            CertificationStatus.CERTIFIED,
        ],
    )
    def test_reviewed_statuses_are_usable(self, status: CertificationStatus) -> None:
        registry = _registry(_profile(_kraken_spot(), status=status))
        assert registry.resolve(_kraken_spot()).status is status

    @pytest.mark.parametrize(
        "status",
        [
            CertificationStatus.CANDIDATE,
            CertificationStatus.SUSPENDED,
            CertificationStatus.STALE,
        ],
    )
    def test_denied_statuses_raise(self, status: CertificationStatus) -> None:
        registry = _registry(_profile(_kraken_spot(), status=status))
        with pytest.raises(UnsupportedProfileError):
            registry.resolve(_kraken_spot())

    def test_capabilities_are_feature_level(self) -> None:
        registry = _registry(
            _profile(
                _kraken_spot(),
                capabilities=frozenset({ProfileCapability.CLIENT_ORDER_ID}),
            )
        )
        profile = registry.resolve(_kraken_spot())

        assert profile.certifies(ProfileCapability.CLIENT_ORDER_ID)
        assert not profile.certifies(ProfileCapability.ORDER_TYPES)
        assert not profile.certifies(ProfileCapability.STREAMS)


class TestConstraints:
    def test_empty_constraints_accept_any_account_and_region(self) -> None:
        profile = _profile(_kraken_spot())
        assert profile.permits(account_mode=None, region=None)
        assert profile.permits(account_mode="hedge", region="EU")

    def test_account_mode_constraint_is_enforced(self) -> None:
        profile = _profile(_kraken_spot(), account_modes=frozenset({"hedge"}))
        assert profile.permits(account_mode="HEDGE")
        assert not profile.permits(account_mode="one-way")
        assert not profile.permits(account_mode=None)

    def test_region_constraint_is_enforced(self) -> None:
        profile = _profile(_kraken_spot(), regions=frozenset({"us"}))
        assert profile.permits(region="us")
        assert not profile.permits(region="EU")
        assert not profile.permits(region=None)

    def test_resolve_applies_constraints(self) -> None:
        registry = _registry(_profile(_kraken_spot(), account_modes=frozenset({"hedge"})))
        with pytest.raises(UnsupportedProfileError, match="does not permit"):
            registry.resolve(_kraken_spot(), account_mode="one-way")
        registry.resolve(_kraken_spot(), account_mode="hedge")


class TestKeyNormalization:
    def test_key_normalizes_exchange_subtype_and_environment(self) -> None:
        key = ExchangeProfileKey(
            " KRAKEN ",
            "spot",  # type: ignore[arg-type]
            " LINEAR ",
            "SANDBOX",  # type: ignore[arg-type]
        )
        assert key.exchange_id == "kraken"
        assert key.market_type is CcxtMarketType.SPOT
        assert key.subtype == "linear"
        assert key.environment is CcxtEnvironment.SANDBOX

    @pytest.mark.parametrize("exchange_id", ["", " ", "Kraken!", "-kraken", "kraken space"])
    def test_invalid_exchange_ids_are_rejected(self, exchange_id: str) -> None:
        with pytest.raises(ValueError, match="exchange id"):
            ExchangeProfileKey(exchange_id, CcxtMarketType.SPOT)

    def test_invalid_subtype_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="subtype"):
            ExchangeProfileKey("kraken", CcxtMarketType.SWAP, "not a subtype!")


class TestRegistryIntegrity:
    def test_duplicate_profiles_are_rejected(self) -> None:
        first = _profile(_kraken_spot())
        second = _profile(_kraken_spot(), status=CertificationStatus.CERTIFIED)
        with pytest.raises(ValueError, match="Duplicate"):
            _registry(first, second)

    def test_lookup_does_not_apply_usable_policy(self) -> None:
        registry = _registry(_profile(_kraken_spot(), status=CertificationStatus.STALE))
        found = registry.lookup(_kraken_spot())
        assert found is not None
        assert found.status is CertificationStatus.STALE
