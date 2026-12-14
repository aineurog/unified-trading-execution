"""Reviewed exchange profiles for the CCXT adapter.

CCXT exposes hundreds of exchanges and flags, but the adapter never enables a
venue because CCXT lists it. Every constructible client must match a profile in
this allowlist exactly, by exchange, market type, subtype, and environment.
Profiles are added only after their order, account, and reconciliation behavior
has been reviewed.

Certification is feature level: a profile may certify client order IDs and
market data while leaving protection or streams unsupported.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import StrEnum

from unified_trading_execution.errors import UnsupportedProfileError

_EXCHANGE_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_SUBTYPE_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


class CcxtMarketType(StrEnum):
    """Market families the adapter may be asked to serve."""

    SPOT = "spot"
    SWAP = "swap"
    FUTURE = "future"
    OPTION = "option"


class CcxtEnvironment(StrEnum):
    """Venue environment for a profile.

    ``LIVE`` reaches real funds. ``SANDBOX`` and ``DEMO`` are venue provided
    test environments; not every venue offers one.
    """

    LIVE = "live"
    SANDBOX = "sandbox"
    DEMO = "demo"


class CertificationStatus(StrEnum):
    """Evidence stage of a reviewed profile.

    Profiles are usable once they reach ``DOCS_REVIEWED``. ``CANDIDATE``,
    ``SUSPENDED``, and ``STALE`` are denied until they are reviewed again.
    """

    CANDIDATE = "candidate"
    DOCS_REVIEWED = "docs_reviewed"
    MOCK_TESTED = "mock_tested"
    SANDBOX_VALIDATED = "sandbox_validated"
    CERTIFIED = "certified"
    SUSPENDED = "suspended"
    STALE = "stale"


class ProfileCapability(StrEnum):
    """Feature level evidence attached to a profile."""

    ORDER_TYPES = "order_types"
    CLIENT_ORDER_ID = "client_order_id"
    POSITION_IDENTITY = "position_identity"
    RECONCILIATION = "reconciliation"
    MARKET_DATA = "market_data"
    PROTECTION = "protection"
    TRAILING = "trailing"
    STREAMS = "streams"


_DENIED_STATUSES = frozenset(
    {
        CertificationStatus.CANDIDATE,
        CertificationStatus.SUSPENDED,
        CertificationStatus.STALE,
    }
)

# Venue families whose account, position, and instrument models need a separate
# review. They are never served through CCXT, even if a future release adds an ID.
EXCLUDED_EXCHANGE_IDS = frozenset({"oanda", "polymarket"})


@dataclass(frozen=True, slots=True)
class ExchangeProfileKey:
    """Exact identity of an exchange profile.

    ``subtype`` distinguishes venue product families that share a market type,
    such as ``linear`` and ``inverse`` swaps. It is ``None`` for a plain spot
    profile.
    """

    exchange_id: str
    market_type: CcxtMarketType
    subtype: str | None = None
    environment: CcxtEnvironment = CcxtEnvironment.LIVE

    def __post_init__(self) -> None:
        exchange_id = self.exchange_id.strip().lower()
        if not _EXCHANGE_ID_PATTERN.fullmatch(exchange_id):
            raise ValueError(f"Invalid CCXT exchange id: {self.exchange_id!r}")
        market_type = CcxtMarketType(str(self.market_type).strip().lower())
        environment = CcxtEnvironment(str(self.environment).strip().lower())
        subtype = self.subtype.strip().lower() if self.subtype is not None else None
        if subtype is not None and not _SUBTYPE_PATTERN.fullmatch(subtype):
            raise ValueError(f"Invalid CCXT profile subtype: {self.subtype!r}")

        object.__setattr__(self, "exchange_id", exchange_id)
        object.__setattr__(self, "market_type", market_type)
        object.__setattr__(self, "subtype", subtype)
        object.__setattr__(self, "environment", environment)


@dataclass(frozen=True, slots=True)
class ProfileCertification:
    """Reviewed evidence for one exchange profile.

    ``capabilities`` lists the features the profile is certified for. Empty
    ``account_modes`` and ``regions`` mean the profile places no constraint.
    """

    key: ExchangeProfileKey
    status: CertificationStatus
    capabilities: frozenset[ProfileCapability] = frozenset()
    account_modes: frozenset[str] = frozenset()
    regions: frozenset[str] = frozenset()
    notes: str = ""

    def __post_init__(self) -> None:
        status = CertificationStatus(self.status)
        capabilities = frozenset(ProfileCapability(c) for c in self.capabilities)
        account_modes = frozenset(str(mode).strip().lower() for mode in self.account_modes)
        regions = frozenset(str(region).strip().upper() for region in self.regions)

        object.__setattr__(self, "status", status)
        object.__setattr__(self, "capabilities", capabilities)
        object.__setattr__(self, "account_modes", account_modes)
        object.__setattr__(self, "regions", regions)

    @property
    def is_usable(self) -> bool:
        """Whether this profile may construct a client."""
        return self.status not in _DENIED_STATUSES

    def permits(self, *, account_mode: str | None = None, region: str | None = None) -> bool:
        """Whether the requested account mode and region satisfy the profile."""
        account_ok = not self.account_modes or (
            (account_mode or "").strip().lower() in self.account_modes
        )
        region_ok = not self.regions or ((region or "").strip().upper() in self.regions)
        return account_ok and region_ok

    def certifies(self, capability: ProfileCapability) -> bool:
        """Whether this profile holds evidence for a feature."""
        return ProfileCapability(capability) in self.capabilities


# Exact profiles already served by a first party adapter. The CCXT adapter never
# takes these over; whole exchange families stay available for other products.
NATIVE_COVERED_PROFILES = frozenset(
    {
        ExchangeProfileKey("binance", CcxtMarketType.SPOT),
        ExchangeProfileKey("binance", CcxtMarketType.SWAP, "linear"),
        ExchangeProfileKey("binance", CcxtMarketType.SWAP, "inverse"),
        ExchangeProfileKey("bybit", CcxtMarketType.SWAP, "linear"),
        ExchangeProfileKey("bybit", CcxtMarketType.SWAP, "inverse"),
        ExchangeProfileKey("hyperliquid", CcxtMarketType.SWAP),
    }
)


@dataclass(frozen=True, slots=True)
class CcxtProfileRegistry:
    """An immutable allowlist of reviewed exchange profiles."""

    profiles: tuple[ProfileCertification, ...]

    def __post_init__(self) -> None:
        seen: set[ExchangeProfileKey] = set()
        for profile in self.profiles:
            key = profile.key
            if key in seen:
                raise ValueError(f"Duplicate CCXT profile: {key}")
            if key.exchange_id in EXCLUDED_EXCHANGE_IDS:
                raise ValueError(f"Exchange is excluded from CCXT use: {key.exchange_id}")
            if key in NATIVE_COVERED_PROFILES:
                raise ValueError(f"Profile is served by a native adapter: {key}")
            seen.add(key)

    def lookup(self, key: ExchangeProfileKey) -> ProfileCertification | None:
        """Return the profile for an exact key, without usability checks."""
        return next((profile for profile in self.profiles if profile.key == key), None)

    def resolve(
        self,
        key: ExchangeProfileKey,
        *,
        account_mode: str | None = None,
        region: str | None = None,
    ) -> ProfileCertification:
        """Return a usable profile or raise :class:`UnsupportedProfileError`."""
        profile = self.lookup(key)
        if profile is None:
            raise UnsupportedProfileError(f"Exchange profile is not reviewed: {key}")
        if not profile.is_usable:
            raise UnsupportedProfileError(
                f"Exchange profile is {profile.status.value} and cannot be used: {key}"
            )
        if not profile.permits(account_mode=account_mode, region=region):
            raise UnsupportedProfileError(
                f"Exchange profile does not permit account mode {account_mode!r} "
                f"or region {region!r}: {key}"
            )
        return profile


# The shipped allowlist. Kraken spot stays a candidate until its first slice
# passes a venue test. OKX linear swaps are validated against the demo
# environment, which is the substitute used because Kraken advertises no sandbox
# at the pinned CCXT release. Gate linear swaps are validated against the
# venue testnet at sandbox_validated. BingX linear swaps are validated
# against the demo environment at certified. Derive linear swaps and Deribit
# linear swaps are validated against the venue testnet at certified. Bitget
# linear swaps stay out of the shipped allowlist until their certification
# record exists.
DEFAULT_PROFILE_REGISTRY = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=ExchangeProfileKey("kraken", CcxtMarketType.SPOT),
            status=CertificationStatus.CANDIDATE,
            notes="Kraken spot, pending first slice certification.",
        ),
        ProfileCertification(
            key=ExchangeProfileKey(
                "okx",
                CcxtMarketType.SWAP,
                "linear",
                CcxtEnvironment.DEMO,
            ),
            status=CertificationStatus.CERTIFIED,
            capabilities=frozenset(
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
            ),
            account_modes=frozenset({"net"}),
            notes=(
                "OKX linear swaps in the demo environment, net position mode. "
                "Trigger orders route through the algo endpoint with an algo "
                "client order id. Validated by the recorded demo conformance run, "
                "including private stream delivery, position protection, and "
                "synthetic trailing."
            ),
        ),
        ProfileCertification(
            key=ExchangeProfileKey(
                "gate",
                CcxtMarketType.SWAP,
                "linear",
                CcxtEnvironment.SANDBOX,
            ),
            status=CertificationStatus.SANDBOX_VALIDATED,
            capabilities=frozenset(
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
            ),
            account_modes=frozenset({"net"}),
            notes=(
                "Gate linear swaps on the venue testnet, net account mode. "
                "Trigger orders route through price_orders and fills backfill "
                "through the settle scoped trades listing after a restart. "
                "Position protection uses owned reduce only trigger orders, and "
                "synthetic trailing ratchets the stop while preserving the take "
                "profit. Streams certify order and fill channels; position and "
                "balance channels are subscribed but publish nothing by design, "
                "and trigger orders are covered by REST reconcile only. "
                "Validated by the recorded testnet conformance runs."
            ),
        ),
        ProfileCertification(
            key=ExchangeProfileKey(
                "bingx",
                CcxtMarketType.SWAP,
                "linear",
                CcxtEnvironment.DEMO,
            ),
            status=CertificationStatus.CERTIFIED,
            capabilities=frozenset(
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
            ),
            account_modes=frozenset({"net"}),
            notes=(
                "BingX linear swaps in the demo environment, net account mode. "
                "Trigger orders share the regular order space and fire into a "
                "child order that inherits the client order id and carries the "
                "triggerOrderId backlink. Position identity is the venue "
                "positionId, and fills join through trade/fillHistory. Position "
                "protection uses owned reduce only market on trigger legs, and "
                "synthetic trailing ratchets the stop while preserving the take "
                "profit. Position stream deltas carry no position identity and "
                "stay REST authoritative. Validated by the recorded demo "
                "conformance runs."
            ),
        ),
        ProfileCertification(
            key=ExchangeProfileKey(
                "derive",
                CcxtMarketType.SWAP,
                "linear",
                CcxtEnvironment.SANDBOX,
            ),
            status=CertificationStatus.CERTIFIED,
            capabilities=frozenset(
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
            ),
            account_modes=frozenset({"net"}),
            notes=(
                "Derive linear swaps on the venue testnet, net account mode. "
                "Margin is held in per risk universe subaccounts; every "
                "private call is scoped to the subaccount covering the "
                "instrument's risk universe. Trigger orders are limit orders "
                "carrying a trigger price and settle in place when they fire, "
                "so there is no market on trigger type and no parent child "
                "pair. Position identity is the derived "
                "subaccount:symbol leg id, and fills join through the order "
                "label echo. Position protection uses two owned reduce only "
                "trigger legs per position, and synthetic trailing ratchets "
                "the stop while preserving the take profit. Position and "
                "balance streams stay REST authoritative: position deltas "
                "carry no position identity, and the balance channel is "
                "subaccount scoped with totals only. Validated by the "
                "recorded testnet conformance runs."
            ),
        ),
        ProfileCertification(
            key=ExchangeProfileKey(
                "deribit",
                CcxtMarketType.SWAP,
                "linear",
                CcxtEnvironment.SANDBOX,
            ),
            status=CertificationStatus.CERTIFIED,
            capabilities=frozenset(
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
            ),
            account_modes=frozenset({"net"}),
            notes=(
                "Deribit linear swaps on the venue testnet, net account mode. "
                "Regular and trigger orders share one order space, and the "
                "client order id travels in the venue label as a reversible "
                "32 hex encoding. Trigger orders fire in place under their "
                "own order id, and a cancelled untriggered trigger resolves "
                "through the trigger order history. Position identity is the "
                "synthesized symbol and side leg id, and fills join through "
                "the venue order id map built from the label echo. Position "
                "protection uses two owned reduce only market on trigger "
                "legs, and synthetic trailing ratchets the stop while "
                "preserving the take profit. There is no position stream, so "
                "positions stay REST authoritative while orders, fills, and "
                "balance stream. Validated by the recorded testnet conformance "
                "runs."
            ),
        ),
    )
)


def resolve_profile(
    key: ExchangeProfileKey,
    *,
    account_mode: str | None = None,
    region: str | None = None,
) -> ProfileCertification:
    """Resolve *key* against the shipped allowlist."""
    return DEFAULT_PROFILE_REGISTRY.resolve(key, account_mode=account_mode, region=region)
