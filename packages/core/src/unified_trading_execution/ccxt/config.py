"""Typed configuration for the CCXT adapter.

The config names the exact exchange profile before any credential is used. It
holds no CCXT objects and imports no vendor SDK, so it can be built while a
core install has no ``ccxt`` extra.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from unified_trading_execution.ccxt.profiles import (
    CcxtEnvironment,
    CcxtMarketType,
    ExchangeProfileKey,
)

_DEFAULT_TIMEOUT_MS = 30_000.0


@dataclass(frozen=True, slots=True)
class CcxtConfig:
    """Connection settings for one exchange profile.

    Credentials are optional so public reads work without keys. Supplying one
    half of a key pair is rejected; a partial login would fail later at the
    venue instead of here.
    """

    exchange_id: str
    market_type: CcxtMarketType = CcxtMarketType.SPOT
    subtype: str | None = None
    environment: CcxtEnvironment = CcxtEnvironment.LIVE
    api_key: str = field(default="", repr=False)
    api_secret: str = field(default="", repr=False)
    password: str = field(default="", repr=False)
    account_mode: str | None = None
    region: str | None = None
    account_id: str | None = None
    enable_rate_limit: bool = True
    timeout_ms: float = _DEFAULT_TIMEOUT_MS
    options: Mapping[str, object] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        key = ExchangeProfileKey(self.exchange_id, self.market_type, self.subtype, self.environment)
        object.__setattr__(self, "exchange_id", key.exchange_id)
        object.__setattr__(self, "market_type", key.market_type)
        object.__setattr__(self, "subtype", key.subtype)
        object.__setattr__(self, "environment", key.environment)

        api_key = self.api_key.strip()
        api_secret = self.api_secret.strip()
        password = self.password.strip()
        if bool(api_key) != bool(api_secret):
            raise ValueError("CcxtConfig requires both api_key and api_secret, or neither")
        if password and not api_key:
            raise ValueError("CcxtConfig requires api_key and api_secret when password is set")
        if self.timeout_ms <= 0:
            raise ValueError("CcxtConfig timeout_ms must be positive")

        options = dict(self.options)
        if "defaultType" in options:
            raise ValueError("CcxtConfig options must not set defaultType; use market_type instead")
        if "defaultSubType" in options:
            raise ValueError("CcxtConfig options must not set defaultSubType; use subtype instead")

        object.__setattr__(self, "api_key", api_key)
        object.__setattr__(self, "api_secret", api_secret)
        object.__setattr__(self, "password", password)
        object.__setattr__(self, "account_mode", _blank_to_none(self.account_mode))
        object.__setattr__(self, "region", _blank_to_none(self.region))
        object.__setattr__(self, "account_id", _blank_to_none(self.account_id))
        object.__setattr__(self, "options", MappingProxyType(options))

    @property
    def profile_key(self) -> ExchangeProfileKey:
        """The exact profile this config selects."""
        return ExchangeProfileKey(
            self.exchange_id, self.market_type, self.subtype, self.environment
        )

    @property
    def has_credentials(self) -> bool:
        """Whether private venue calls are configured."""
        return bool(self.api_key)


def _blank_to_none(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None
