"""Default deny survives catalog and version changes.

The shipped allowlist enables only exact reviewed profiles. These tests prove
that a new catalog entry, a new market family or environment, a newly added
profile for a sibling family, and a bump that marks evidence stale never enable
a client by themselves.
"""

from __future__ import annotations

import ccxt
import pytest

from unified_trading_execution.ccxt.profiles import (
    DEFAULT_PROFILE_REGISTRY,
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

OKX_LINEAR_DEMO = ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)
GATE_LINEAR_SANDBOX = ExchangeProfileKey(
    "gate", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
)
BINGX_LINEAR_DEMO = ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)
DERIVE_LINEAR_SANDBOX = ExchangeProfileKey(
    "derive", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
)
DERIBIT_LINEAR_SANDBOX = ExchangeProfileKey(
    "deribit", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
)
BITGET_LINEAR_DEMO = ExchangeProfileKey(
    "bitget", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO
)


def _profile(
    key: ExchangeProfileKey,
    *,
    status: CertificationStatus = CertificationStatus.MOCK_TESTED,
    capabilities: frozenset[ProfileCapability] = frozenset(),
) -> ProfileCertification:
    return ProfileCertification(key=key, status=status, capabilities=capabilities)


class TestShippedEnablement:
    def test_only_the_reviewed_profiles_are_usable(self) -> None:
        usable = {profile.key for profile in DEFAULT_PROFILE_REGISTRY.profiles if profile.is_usable}

        assert usable == {
            OKX_LINEAR_DEMO,
            GATE_LINEAR_SANDBOX,
            BINGX_LINEAR_DEMO,
            DERIVE_LINEAR_SANDBOX,
            DERIBIT_LINEAR_SANDBOX,
        }

    def test_okx_certifies_exactly_the_reviewed_features(self) -> None:
        okx = DEFAULT_PROFILE_REGISTRY.resolve(OKX_LINEAR_DEMO, account_mode="net")

        assert okx.capabilities == frozenset(
            {
                ProfileCapability.ORDER_TYPES,
                ProfileCapability.CLIENT_ORDER_ID,
                ProfileCapability.POSITION_IDENTITY,
                ProfileCapability.RECONCILIATION,
                ProfileCapability.MARKET_DATA,
                ProfileCapability.PROTECTION,
                ProfileCapability.TRAILING,
                ProfileCapability.STREAMS,
            }
        )

    def test_gate_certifies_exactly_the_reviewed_features(self) -> None:
        gate = DEFAULT_PROFILE_REGISTRY.resolve(GATE_LINEAR_SANDBOX, account_mode="net")

        assert gate.capabilities == frozenset(
            {
                ProfileCapability.ORDER_TYPES,
                ProfileCapability.CLIENT_ORDER_ID,
                ProfileCapability.POSITION_IDENTITY,
                ProfileCapability.RECONCILIATION,
                ProfileCapability.MARKET_DATA,
                ProfileCapability.PROTECTION,
                ProfileCapability.TRAILING,
                ProfileCapability.STREAMS,
            }
        )

    def test_bingx_certifies_exactly_the_reviewed_features(self) -> None:
        bingx = DEFAULT_PROFILE_REGISTRY.resolve(BINGX_LINEAR_DEMO, account_mode="net")

        assert bingx.capabilities == frozenset(
            {
                ProfileCapability.ORDER_TYPES,
                ProfileCapability.CLIENT_ORDER_ID,
                ProfileCapability.POSITION_IDENTITY,
                ProfileCapability.RECONCILIATION,
                ProfileCapability.MARKET_DATA,
                ProfileCapability.PROTECTION,
                ProfileCapability.TRAILING,
                ProfileCapability.STREAMS,
            }
        )

    def test_derive_certifies_exactly_the_reviewed_features(self) -> None:
        derive = DEFAULT_PROFILE_REGISTRY.resolve(DERIVE_LINEAR_SANDBOX, account_mode="net")

        assert derive.capabilities == frozenset(
            {
                ProfileCapability.ORDER_TYPES,
                ProfileCapability.CLIENT_ORDER_ID,
                ProfileCapability.POSITION_IDENTITY,
                ProfileCapability.RECONCILIATION,
                ProfileCapability.MARKET_DATA,
                ProfileCapability.PROTECTION,
                ProfileCapability.TRAILING,
                ProfileCapability.STREAMS,
            }
        )

    def test_deribit_certifies_exactly_the_reviewed_features(self) -> None:
        deribit = DEFAULT_PROFILE_REGISTRY.resolve(DERIBIT_LINEAR_SANDBOX, account_mode="net")

        assert deribit.capabilities == frozenset(
            {
                ProfileCapability.ORDER_TYPES,
                ProfileCapability.CLIENT_ORDER_ID,
                ProfileCapability.POSITION_IDENTITY,
                ProfileCapability.RECONCILIATION,
                ProfileCapability.MARKET_DATA,
                ProfileCapability.PROTECTION,
                ProfileCapability.TRAILING,
                ProfileCapability.STREAMS,
            }
        )

    def test_bitget_is_held_until_its_record_exists(self) -> None:
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            DEFAULT_PROFILE_REGISTRY.resolve(BITGET_LINEAR_DEMO)


class TestCatalogChanges:
    def test_every_catalog_exchange_is_denied_without_a_profile(self) -> None:
        for exchange_id in ccxt.exchanges:
            for key in (
                ExchangeProfileKey(exchange_id, CcxtMarketType.SPOT),
                ExchangeProfileKey(exchange_id, CcxtMarketType.SWAP, "linear"),
            ):
                with pytest.raises(UnsupportedProfileError, match=r"not reviewed|cannot be used"):
                    resolve_profile(key)

    def test_adding_one_profile_does_not_enable_a_sibling_family(self) -> None:
        bitget_spot = ExchangeProfileKey("bitget", CcxtMarketType.SPOT)
        registry = CcxtProfileRegistry(
            (_profile(bitget_spot, status=CertificationStatus.DOCS_REVIEWED),)
        )

        assert registry.resolve(bitget_spot).status is CertificationStatus.DOCS_REVIEWED
        with pytest.raises(UnsupportedProfileError, match="not reviewed"):
            registry.resolve(ExchangeProfileKey("bitget", CcxtMarketType.SWAP, "linear"))


class TestMarketAndEnvironmentScope:
    @pytest.mark.parametrize(
        "key",
        [
            ExchangeProfileKey("okx", CcxtMarketType.SPOT, environment=CcxtEnvironment.DEMO),
            ExchangeProfileKey("okx", CcxtMarketType.FUTURE, environment=CcxtEnvironment.DEMO),
            ExchangeProfileKey("okx", CcxtMarketType.OPTION, environment=CcxtEnvironment.DEMO),
            ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("okx", CcxtMarketType.SWAP, "inverse", CcxtEnvironment.DEMO),
            ExchangeProfileKey("kraken", CcxtMarketType.SPOT),
            ExchangeProfileKey("kraken", CcxtMarketType.FUTURE),
            ExchangeProfileKey("kraken", CcxtMarketType.SPOT, environment=CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("bingx", CcxtMarketType.SPOT, environment=CcxtEnvironment.DEMO),
            ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.LIVE),
            ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("bingx", CcxtMarketType.SWAP, "inverse", CcxtEnvironment.DEMO),
            ExchangeProfileKey("derive", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("derive", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO),
            ExchangeProfileKey("derive", CcxtMarketType.SWAP, "linear", CcxtEnvironment.LIVE),
            ExchangeProfileKey("derive", CcxtMarketType.SPOT, environment=CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("derive", CcxtMarketType.SWAP, "inverse", CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "linear"),
            ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO),
            ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "linear", CcxtEnvironment.LIVE),
            ExchangeProfileKey("deribit", CcxtMarketType.SPOT, environment=CcxtEnvironment.SANDBOX),
            ExchangeProfileKey("deribit", CcxtMarketType.SWAP, "inverse", CcxtEnvironment.SANDBOX),
        ],
    )
    def test_unreviewed_variants_are_denied(self, key: ExchangeProfileKey) -> None:
        with pytest.raises(UnsupportedProfileError):
            resolve_profile(key)


class TestVersionChanges:
    @pytest.mark.parametrize(
        "status",
        [
            CertificationStatus.STALE,
            CertificationStatus.SUSPENDED,
            CertificationStatus.CANDIDATE,
        ],
    )
    def test_evidence_loss_disables_a_profile(self, status: CertificationStatus) -> None:
        registry = CcxtProfileRegistry(
            (
                _profile(
                    OKX_LINEAR_DEMO,
                    status=status,
                    capabilities=frozenset({ProfileCapability.ORDER_TYPES}),
                ),
            )
        )

        with pytest.raises(UnsupportedProfileError, match=status.value):
            registry.resolve(OKX_LINEAR_DEMO, account_mode="net")
