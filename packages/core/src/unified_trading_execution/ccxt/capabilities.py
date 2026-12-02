"""Honest, profile scoped capability matrix for the CCXT adapter.

A profile records the capabilities it has evidence for. An adapter reports the
capabilities its reviewed implementation can actually serve for one instrument.
The matrix joins the two: a feature is enabled only when the profile certifies
it *and* the implementation exposes it. Nothing is inferred from CCXT ``has``
flags at call time, and a denied or stale profile enables nothing even when its
evidence set is populated.

The same records render the user facing documentation table, so the docs and
the runtime answer cannot drift apart.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from unified_trading_execution.adapter import (
    MarketDataCapability,
    PositionProtectionCapability,
    TrailingCapability,
)
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.types.enums import OrderType
from unified_trading_execution.types.instrument import Instrument

_POSITION_MARKET_TYPES = frozenset(
    {CcxtMarketType.SWAP, CcxtMarketType.FUTURE, CcxtMarketType.OPTION}
)


def empty_market_data() -> MarketDataCapability:
    """Return the capability of an adapter that serves no market data."""
    return MarketDataCapability(
        ticker_bases=frozenset(),
        min_ticker_interval_seconds=0.0,
        candle_timeframes=frozenset(),
        streaming_ticker=False,
    )


def unsupported_position_protection() -> PositionProtectionCapability:
    """Return the capability of an adapter with no position protection."""
    return PositionProtectionCapability(
        supported=False,
        can_set_stop=False,
        can_set_take_profit=False,
        can_clear_stop=False,
        can_clear_take_profit=False,
        preserves_unmentioned_side=False,
        trigger_bases=frozenset(),
        min_reprice_interval_seconds=0.0,
        reprice_gap=False,
    )


def unsupported_native_trailing() -> TrailingCapability:
    """Return the capability of an adapter with no native trailing stop."""
    return TrailingCapability(
        supported=False,
        offset_types=frozenset(),
        bases=frozenset(),
        activations=frozenset(),
        supports_step=False,
        supports_initial_stop=False,
        supports_take_profit=False,
        position_scoped=False,
        min_reprice_interval_seconds=0.0,
    )


@dataclass(frozen=True, slots=True)
class CcxtCapabilityMatrix:
    """What one profile can serve, and the evidence behind that answer.

    ``recorded`` is the profile's reviewed evidence. ``enabled`` is the subset
    that is usable and backed by the implementation: a capability is never
    enabled by evidence alone, and a denied profile enables nothing.
    ``instrument`` is ``None`` for a profile level row that has no live market
    data attached.
    """

    profile_key: ExchangeProfileKey
    certification_status: CertificationStatus
    usable: bool
    recorded: frozenset[ProfileCapability]
    order_types: frozenset[OrderType]
    market_data: MarketDataCapability
    position_protection: PositionProtectionCapability
    native_trailing: TrailingCapability
    private_streams: bool
    instrument: Instrument | None = None

    @property
    def has_position_legs(self) -> bool:
        """Whether the market family exposes terminal position legs."""
        return self.profile_key.market_type in _POSITION_MARKET_TYPES

    @property
    def client_order_id(self) -> bool:
        """Whether the profile certifies a client order ID round trip."""
        return self.certifies(ProfileCapability.CLIENT_ORDER_ID)

    @property
    def position_identity(self) -> bool:
        """Whether the profile certifies stable position leg identity."""
        return self.has_position_legs and self.certifies(ProfileCapability.POSITION_IDENTITY)

    @property
    def reconciliation(self) -> bool:
        """Whether the profile certifies reconciliation fidelity."""
        return self.certifies(ProfileCapability.RECONCILIATION)

    @property
    def _protection_enabled(self) -> bool:
        return (
            self.usable
            and self.certifies(ProfileCapability.PROTECTION)
            and self.position_protection.supported
        )

    @property
    def synthetic_trailing(self) -> bool:
        """Whether core synthetic trailing has every safety prerequisite.

        Synthetic trailing needs position protection that can set a stop while
        preserving the unmentioned side, plus a samplable ticker basis. An
        ATR request additionally needs candles, checked per request by core.
        """
        protection = self.position_protection
        return (
            self._protection_enabled
            and protection.can_set_stop
            and protection.preserves_unmentioned_side
            and bool(self.market_data.ticker_bases)
        )

    @property
    def enabled(self) -> frozenset[ProfileCapability]:
        """Return every capability this profile can serve right now."""
        if not self.usable:
            return frozenset()

        enabled: set[ProfileCapability] = set()
        if self.certifies(ProfileCapability.ORDER_TYPES):
            enabled.add(ProfileCapability.ORDER_TYPES)
        if self.client_order_id:
            enabled.add(ProfileCapability.CLIENT_ORDER_ID)
        if self.position_identity:
            enabled.add(ProfileCapability.POSITION_IDENTITY)
        if self.reconciliation:
            enabled.add(ProfileCapability.RECONCILIATION)
        if self.certifies(ProfileCapability.MARKET_DATA) and (
            self.market_data.ticker_bases or self.market_data.candle_timeframes
        ):
            enabled.add(ProfileCapability.MARKET_DATA)
        if self._protection_enabled:
            enabled.add(ProfileCapability.PROTECTION)
        if self.certifies(ProfileCapability.TRAILING) and (
            self.native_trailing.supported or self.synthetic_trailing
        ):
            enabled.add(ProfileCapability.TRAILING)
        if self.certifies(ProfileCapability.STREAMS) and self.private_streams:
            enabled.add(ProfileCapability.STREAMS)
        return frozenset(enabled)

    @property
    def denied(self) -> frozenset[ProfileCapability]:
        """Return every capability this profile does not serve."""
        return frozenset(ProfileCapability) - self.enabled

    def certifies(self, capability: ProfileCapability) -> bool:
        """Whether the profile recorded evidence for *capability*."""
        return ProfileCapability(capability) in self.recorded

    def supports(self, capability: ProfileCapability) -> bool:
        """Whether this profile can serve *capability* right now."""
        return ProfileCapability(capability) in self.enabled


def build_capability_matrix(
    profile: ProfileCertification,
    *,
    order_types: frozenset[OrderType] = frozenset(),
    market_data: MarketDataCapability | None = None,
    position_protection: PositionProtectionCapability | None = None,
    native_trailing: TrailingCapability | None = None,
    private_streams: bool = False,
    instrument: Instrument | None = None,
) -> CcxtCapabilityMatrix:
    """Join reviewed evidence with implementation capabilities.

    Runtime capability objects describe what the adapter can do; they do not
    by themselves enable a feature. Omitted objects mean the implementation
    serves nothing for that feature, which is also the row a denied profile
    produces when no client is constructed.
    """
    return CcxtCapabilityMatrix(
        profile_key=profile.key,
        certification_status=profile.status,
        usable=profile.is_usable,
        recorded=profile.capabilities,
        order_types=order_types,
        market_data=market_data if market_data is not None else empty_market_data(),
        position_protection=(
            position_protection
            if position_protection is not None
            else unsupported_position_protection()
        ),
        native_trailing=(
            native_trailing if native_trailing is not None else unsupported_native_trailing()
        ),
        private_streams=private_streams,
        instrument=instrument,
    )


def capability_matrix_rows(
    matrices: Iterable[CcxtCapabilityMatrix],
) -> tuple[Mapping[str, str], ...]:
    """Render matrices as the deterministic rows the documentation table uses.

    Every value is a string so a docs generator can emit the table without
    reaching back into adapter objects. Unsupported capabilities render as
    ``"no"``; they are never inferred from a vendor flag.
    """
    rows: list[Mapping[str, str]] = []
    for matrix in matrices:
        bases = ",".join(sorted(basis.value for basis in matrix.market_data.ticker_bases))
        timeframes = ",".join(
            sorted(timeframe.value for timeframe in matrix.market_data.candle_timeframes)
        )
        order_types = ",".join(sorted(order_type.value for order_type in matrix.order_types))
        rows.append(
            {
                "exchange": matrix.profile_key.exchange_id,
                "market_type": matrix.profile_key.market_type.value,
                "subtype": matrix.profile_key.subtype or "",
                "environment": matrix.profile_key.environment.value,
                "certification": matrix.certification_status.value,
                "usable": _yes_no(matrix.usable),
                "order_types": order_types,
                "client_order_id": _yes_no(matrix.supports(ProfileCapability.CLIENT_ORDER_ID)),
                "position_identity": _yes_no(matrix.supports(ProfileCapability.POSITION_IDENTITY)),
                "reconciliation": _yes_no(matrix.supports(ProfileCapability.RECONCILIATION)),
                "ticker_bases": bases,
                "candle_timeframes": timeframes,
                "position_protection": _yes_no(matrix.supports(ProfileCapability.PROTECTION)),
                "native_trailing": _yes_no(
                    matrix.supports(ProfileCapability.TRAILING) and matrix.native_trailing.supported
                ),
                "synthetic_trailing": _yes_no(matrix.synthetic_trailing),
                "private_streams": _yes_no(matrix.supports(ProfileCapability.STREAMS)),
            }
        )
    return tuple(rows)


def _yes_no(value: bool) -> str:
    return "yes" if value else "no"
