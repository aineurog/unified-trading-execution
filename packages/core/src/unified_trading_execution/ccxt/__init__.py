"""CCXT adapter package.

The vendor SDK is imported lazily. A core install without the ``ccxt`` extra
must import this package without touching CCXT, and the adapter module is only
loaded when one of its public names is first accessed.
"""

from __future__ import annotations

from importlib import import_module
from typing import Any

__all__ = [
    "DEFAULT_PROFILE_REGISTRY",
    "CcxtAdapter",
    "CcxtCapabilityMatrix",
    "CcxtConfig",
    "CcxtEnvironment",
    "CcxtMarketType",
    "CcxtProbeReport",
    "CcxtProfileRegistry",
    "CcxtRateLimitTracker",
    "CertificationStatus",
    "ExchangeProfileKey",
    "ProbeCheck",
    "ProbeStatus",
    "ProfileCapability",
    "ProfileCertification",
    "RateLimitProvenance",
    "build_capability_matrix",
    "capability_matrix_rows",
    "probe_ccxt",
    "resolve_profile",
]

_LAZY: dict[str, tuple[str, str]] = {
    "CcxtAdapter": ("unified_trading_execution.ccxt.adapter", "CcxtAdapter"),
    "CcxtCapabilityMatrix": (
        "unified_trading_execution.ccxt.capabilities",
        "CcxtCapabilityMatrix",
    ),
    "build_capability_matrix": (
        "unified_trading_execution.ccxt.capabilities",
        "build_capability_matrix",
    ),
    "capability_matrix_rows": (
        "unified_trading_execution.ccxt.capabilities",
        "capability_matrix_rows",
    ),
    "CcxtConfig": ("unified_trading_execution.ccxt.config", "CcxtConfig"),
    "CcxtProbeReport": (
        "unified_trading_execution.ccxt.probe",
        "CcxtProbeReport",
    ),
    "ProbeCheck": ("unified_trading_execution.ccxt.probe", "ProbeCheck"),
    "ProbeStatus": ("unified_trading_execution.ccxt.probe", "ProbeStatus"),
    "probe_ccxt": ("unified_trading_execution.ccxt.probe", "probe_ccxt"),
    "DEFAULT_PROFILE_REGISTRY": (
        "unified_trading_execution.ccxt.profiles",
        "DEFAULT_PROFILE_REGISTRY",
    ),
    "CcxtEnvironment": ("unified_trading_execution.ccxt.profiles", "CcxtEnvironment"),
    "CcxtMarketType": ("unified_trading_execution.ccxt.profiles", "CcxtMarketType"),
    "CcxtProfileRegistry": (
        "unified_trading_execution.ccxt.profiles",
        "CcxtProfileRegistry",
    ),
    "CertificationStatus": (
        "unified_trading_execution.ccxt.profiles",
        "CertificationStatus",
    ),
    "ExchangeProfileKey": (
        "unified_trading_execution.ccxt.profiles",
        "ExchangeProfileKey",
    ),
    "ProfileCapability": (
        "unified_trading_execution.ccxt.profiles",
        "ProfileCapability",
    ),
    "ProfileCertification": (
        "unified_trading_execution.ccxt.profiles",
        "ProfileCertification",
    ),
    "resolve_profile": ("unified_trading_execution.ccxt.profiles", "resolve_profile"),
    "CcxtRateLimitTracker": (
        "unified_trading_execution.ccxt.rate_limits",
        "CcxtRateLimitTracker",
    ),
    "RateLimitProvenance": (
        "unified_trading_execution.ccxt.rate_limits",
        "RateLimitProvenance",
    ),
}


def __getattr__(name: str) -> Any:
    target = _LAZY.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attribute = target
    value = getattr(import_module(module_name), attribute)
    globals()[name] = value
    return value
