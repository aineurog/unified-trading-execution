"""Venue behaviors for reviewed CCXT profiles.

Each reviewed profile resolves exactly one :class:`VenueBehavior`. The map is
static so a new venue is one module plus one entry, and every profile without an
entry keeps the unified default. Environment is deliberately not part of the
match: a venue's order, position, and protection semantics do not change with
the endpoint set, so a demo or sandbox variant of a known venue reuses its
behavior instead of silently falling back to the generic path.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    ExchangeProfileKey,
    ProfileCertification,
)
from unified_trading_execution.ccxt.venues.aster import AsterLinearSwapBehavior
from unified_trading_execution.ccxt.venues.base import VenueBehavior
from unified_trading_execution.ccxt.venues.bingx import BingXLinearSwapBehavior
from unified_trading_execution.ccxt.venues.bitfinex import BitfinexLinearSwapBehavior
from unified_trading_execution.ccxt.venues.bitget import BitgetLinearSwapBehavior
from unified_trading_execution.ccxt.venues.blofin import BlofinLinearSwapBehavior
from unified_trading_execution.ccxt.venues.deribit import DeribitLinearSwapBehavior
from unified_trading_execution.ccxt.venues.derive import DeriveLinearSwapBehavior
from unified_trading_execution.ccxt.venues.gate import GateLinearSwapBehavior
from unified_trading_execution.ccxt.venues.grvt import GrvtLinearSwapBehavior
from unified_trading_execution.ccxt.venues.kraken import KrakenSpotBehavior
from unified_trading_execution.ccxt.venues.nado import NadoLinearSwapBehavior
from unified_trading_execution.ccxt.venues.okx import OkxLinearSwapBehavior
from unified_trading_execution.ccxt.venues.woofipro import WoofiProLinearSwapBehavior

if TYPE_CHECKING:
    from unified_trading_execution.ccxt.adapter import CcxtAdapter

VENUE_BEHAVIORS: Mapping[ExchangeProfileKey, type[VenueBehavior]] = {
    ExchangeProfileKey("kraken", CcxtMarketType.SPOT): KrakenSpotBehavior,
    ExchangeProfileKey(
        "okx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO
    ): OkxLinearSwapBehavior,
    ExchangeProfileKey(
        "bitget", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO
    ): BitgetLinearSwapBehavior,
    ExchangeProfileKey(
        "gate", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
    ): GateLinearSwapBehavior,
    ExchangeProfileKey(
        "bingx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO
    ): BingXLinearSwapBehavior,
    ExchangeProfileKey(
        "derive", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
    ): DeriveLinearSwapBehavior,
    ExchangeProfileKey(
        "deribit", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
    ): DeribitLinearSwapBehavior,
    ExchangeProfileKey(
        "blofin", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO
    ): BlofinLinearSwapBehavior,
    ExchangeProfileKey(
        "woofipro", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
    ): WoofiProLinearSwapBehavior,
    ExchangeProfileKey(
        "grvt", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
    ): GrvtLinearSwapBehavior,
    ExchangeProfileKey(
        "aster", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
    ): AsterLinearSwapBehavior,
    ExchangeProfileKey(
        "nado", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
    ): NadoLinearSwapBehavior,
    # Bitfinex paper trading lives on the production host behind TEST pairs,
    # so the profile environment is ``live`` — there is no separate endpoint.
    ExchangeProfileKey(
        "bitfinex", CcxtMarketType.SWAP, "linear", CcxtEnvironment.LIVE
    ): BitfinexLinearSwapBehavior,
}


def _venue_identity(key: ExchangeProfileKey) -> tuple[str, CcxtMarketType, str | None]:
    return (key.exchange_id, key.market_type, key.subtype)


def resolve_venue_behavior(profile: ProfileCertification, adapter: CcxtAdapter) -> VenueBehavior:
    """Return the behavior for *profile*, or the unified default."""
    identity = _venue_identity(profile.key)
    for key, behavior_type in VENUE_BEHAVIORS.items():
        if _venue_identity(key) == identity:
            return behavior_type(adapter)
    return VenueBehavior(adapter)
