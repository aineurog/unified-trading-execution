"""Contract suite every CCXT venue behavior must satisfy.

The static map in :mod:`unified_trading_execution.ccxt.venues` is the only
place a profile key binds to a venue module. This suite proves three properties
for that map and the behaviors it resolves:

* resolution picks exactly one behavior per venue identity and falls back to
  the unified default otherwise, regardless of environment;
* the capability matrix reports a feature only when the profile certifies it
  and the behavior declares it on a connected client;
* a behavior that declares position protection can set, read, preserve, and
  clear owned legs, including on a flat position.

The focused venue fakes come from the detailed unit suites so this contract
cannot drift from the fixtures those suites already exercise.
"""

from __future__ import annotations

import importlib.util
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
from types import ModuleType
from typing import Any

import ccxt.async_support as ccxt_async
import pytest

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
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
from unified_trading_execution.ccxt.venues import VENUE_BEHAVIORS, resolve_venue_behavior
from unified_trading_execution.ccxt.venues.base import VenueBehavior
from unified_trading_execution.ccxt.venues.okx import OkxLinearSwapBehavior
from unified_trading_execution.errors import UnsupportedProfileError
from unified_trading_execution.types.enums import AssetClass
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import TpSlAttachment

_UNIT_DIR = Path(__file__).resolve().parents[1] / "unit"


def _load_test_module(name: str) -> ModuleType:
    """Load a sibling unit suite so both suites share one focused fake."""
    path = _UNIT_DIR / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_contract_{name}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_CAPS = _load_test_module("test_capabilities")
_OKX = _load_test_module("test_okx_protection")
_BITGET = _load_test_module("test_bitget_adapter")
_GATE = _load_test_module("test_gate_adapter")
_BINGX = _load_test_module("test_bingx_adapter")
_DERIVE = _load_test_module("test_derive_adapter")
_DERIBIT = _load_test_module("test_deribit_adapter")
_BLOFIN = _load_test_module("test_blofin_adapter")
_WOOFI = _load_test_module("test_woofipro_adapter")
_GRVT = _load_test_module("test_grvt_adapter")
_BITFINEX = _load_test_module("test_bitfinex_adapter")
_NADO = _load_test_module("test_nado_adapter")
_ASTER = _load_test_module("test_aster_adapter")

SWAP = CcxtMarketType.SWAP
DEMO = CcxtEnvironment.DEMO
SANDBOX = CcxtEnvironment.SANDBOX
PROTECTION = ProfileCapability.PROTECTION

KRAKEN_SPOT = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
)
OKX_KEY = ExchangeProfileKey("okx", SWAP, "linear", DEMO)
BITGET_KEY = ExchangeProfileKey("bitget", SWAP, "linear", DEMO)
GATE_KEY = ExchangeProfileKey("gate", SWAP, "linear", SANDBOX)
BINGX_KEY = ExchangeProfileKey("bingx", SWAP, "linear", DEMO)
DERIVE_KEY = ExchangeProfileKey("derive", SWAP, "linear", SANDBOX)
DERIBIT_KEY = ExchangeProfileKey("deribit", SWAP, "linear", SANDBOX)
BLOFIN_KEY = ExchangeProfileKey("blofin", SWAP, "linear", DEMO)
WOOFI_KEY = ExchangeProfileKey("woofipro", SWAP, "linear", SANDBOX)
GRVT_KEY = ExchangeProfileKey("grvt", SWAP, "linear", SANDBOX)
LIVE = CcxtEnvironment.LIVE
BITFINEX_KEY = ExchangeProfileKey("bitfinex", SWAP, "linear", LIVE)
NADO_KEY = ExchangeProfileKey("nado", SWAP, "linear", SANDBOX)
ASTER_KEY = ExchangeProfileKey("aster", SWAP, "linear", SANDBOX)


def _registry_for(key: ExchangeProfileKey) -> CcxtProfileRegistry:
    return CcxtProfileRegistry(
        (ProfileCertification(key=key, status=CertificationStatus.MOCK_TESTED),)
    )


def _adapter_for(key: ExchangeProfileKey) -> CcxtAdapter:
    return CcxtAdapter(
        CcxtConfig(
            key.exchange_id,
            market_type=key.market_type,
            subtype=key.subtype,
            environment=key.environment,
        ),
        profile_registry=_registry_for(key),
    )


def _identity(key: ExchangeProfileKey) -> tuple[str, CcxtMarketType, str | None]:
    return (key.exchange_id, key.market_type, key.subtype)


# ---------------------------------------------------------------------------
# Resolution
# ---------------------------------------------------------------------------


def test_each_venue_identity_maps_to_one_behavior() -> None:
    identities = [_identity(key) for key in VENUE_BEHAVIORS]
    assert len(identities) == len(set(identities))
    assert all(issubclass(behavior, VenueBehavior) for behavior in VENUE_BEHAVIORS.values())


def test_mapped_profiles_resolve_the_mapped_behavior() -> None:
    for key, behavior_type in VENUE_BEHAVIORS.items():
        adapter = _adapter_for(key)
        assert type(adapter._behavior) is behavior_type


def test_resolution_ignores_the_environment() -> None:
    profile = ProfileCertification(key=OKX_KEY, status=CertificationStatus.MOCK_TESTED)
    adapter = _adapter_for(OKX_KEY)

    for environment in CcxtEnvironment:
        variant = replace(profile, key=replace(profile.key, environment=environment))
        assert type(resolve_venue_behavior(variant, adapter)) is OkxLinearSwapBehavior


def test_unmapped_identity_uses_the_unified_default() -> None:
    key = ExchangeProfileKey("kraken", SWAP, "linear")
    adapter = _adapter_for(key)

    assert type(adapter._behavior) is VenueBehavior


def test_every_shipped_profile_reaches_the_behavior_suite() -> None:
    for profile in DEFAULT_PROFILE_REGISTRY.profiles:
        matches = [
            behavior
            for key, behavior in VENUE_BEHAVIORS.items()
            if _identity(key) == _identity(profile.key)
        ]
        assert len(matches) == 1, profile.key


def test_denied_shipped_profiles_do_not_resolve_through_the_allowlist() -> None:
    for profile in DEFAULT_PROFILE_REGISTRY.profiles:
        if profile.is_usable:
            continue
        with pytest.raises(UnsupportedProfileError):
            resolve_profile(profile.key)


def test_held_out_venue_is_denied_by_the_shipped_allowlist() -> None:
    with pytest.raises(UnsupportedProfileError):
        resolve_profile(BITGET_KEY)


def test_every_shipped_profile_venue_is_mapped() -> None:
    mapped = {_identity(key) for key in VENUE_BEHAVIORS}
    shipped = {_identity(profile.key) for profile in DEFAULT_PROFILE_REGISTRY.profiles}

    assert shipped <= mapped


# ---------------------------------------------------------------------------
# Capability truth
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ProtectedVenue:
    """One venue whose behavior declares and implements position protection."""

    name: str
    connect: Callable[
        [pytest.MonkeyPatch, frozenset[ProfileCapability]],
        Awaitable[tuple[CcxtAdapter, Any]],
    ]
    instrument: Instrument
    position_id: str
    take_profit_price: str
    stop_loss_price: str
    seed_open: Callable[[Any], None]
    seed_flat: Callable[[Any], None]
    protective_count: Callable[[Any], int]


@dataclass(frozen=True)
class OrderTypeVenue:
    """One venue whose behavior declares its accepted order types."""

    name: str
    connect: Callable[[pytest.MonkeyPatch], Awaitable[tuple[CcxtAdapter, Any]]]
    instrument: Instrument


async def _connect_okx(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _OKX.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "okx", recording)
    return await _OKX.connected(recording, _OKX.registry(*capabilities))


async def _connect_bitget(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _BITGET.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "bitget", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=BITGET_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "bitget",
        market_type=SWAP,
        subtype="linear",
        environment=DEMO,
        account_mode="net",
        options={"uta": False},
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


async def _connect_gate(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _GATE.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "gate", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=GATE_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "gate",
        market_type=SWAP,
        subtype="linear",
        environment=SANDBOX,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


async def _connect_bingx(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _BINGX.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "bingx", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=BINGX_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "bingx",
        market_type=SWAP,
        subtype="linear",
        environment=DEMO,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


async def _connect_derive(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _DERIVE.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "derive", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=DERIVE_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "derive",
        market_type=SWAP,
        subtype="linear",
        environment=SANDBOX,
        account_mode="net",
        options={"subaccount_id": _DERIVE.SUBACCOUNT_ID},
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


async def _connect_deribit(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _DERIBIT.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "deribit", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=DERIBIT_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "deribit",
        market_type=SWAP,
        subtype="linear",
        environment=SANDBOX,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


async def _connect_blofin(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _BLOFIN.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "blofin", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=BLOFIN_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "blofin",
        market_type=SWAP,
        subtype="linear",
        environment=DEMO,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


async def _connect_woofipro(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _WOOFI.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "woofipro", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=WOOFI_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "woofipro",
        market_type=SWAP,
        subtype="linear",
        environment=SANDBOX,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


async def _connect_grvt(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _GRVT.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "grvt", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=GRVT_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "grvt",
        market_type=SWAP,
        subtype="linear",
        environment=SANDBOX,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


async def _connect_bitfinex(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _BITFINEX.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "bitfinex", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=BITFINEX_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "bitfinex",
        market_type=SWAP,
        subtype="linear",
        environment=LIVE,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


def _seed_bitfinex_open(exchange: Any) -> None:
    exchange.positions = [_BITFINEX.make_position()]


def _seed_bitfinex_flat(exchange: Any) -> None:
    exchange.positions = [_BITFINEX.make_position(0.0)]


def _bitfinex_protective_count(exchange: Any) -> int:
    return sum(1 for entry in exchange.open_orders.values() if _BITFINEX.is_protection(entry))


async def _connect_nado(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _NADO.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "nado", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=NADO_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "nado",
        market_type=SWAP,
        subtype="linear",
        environment=SANDBOX,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


def _seed_nado_open(exchange: Any) -> None:
    exchange.positions = [_NADO.make_position()]


def _seed_nado_flat(exchange: Any) -> None:
    exchange.positions = [_NADO.make_position(contracts=0.0, side=None)]


def _nado_protective_count(exchange: Any) -> int:
    return len(_NADO.open_protection(exchange))


async def _connect_aster(
    monkeypatch: pytest.MonkeyPatch,
    capabilities: frozenset[ProfileCapability],
) -> tuple[CcxtAdapter, Any]:
    recording = _ASTER.RecordingFactory()
    monkeypatch.setattr(ccxt_async, "aster", recording)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=ASTER_KEY,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=frozenset(capabilities),
            ),
        )
    )
    config = CcxtConfig(
        "aster",
        market_type=SWAP,
        subtype="linear",
        environment=SANDBOX,
        account_mode="net",
    )
    adapter = CcxtAdapter(config, profile_registry=registry)
    await adapter.connect()
    return adapter, recording.instances[0]


def _seed_aster_open(exchange: Any) -> None:
    exchange.positions = [_ASTER.make_position()]


def _seed_aster_flat(exchange: Any) -> None:
    exchange.positions = [_ASTER.make_position(contracts=0.0, side=None)]


def _aster_protective_count(exchange: Any) -> int:
    return len(_ASTER.open_protection(exchange))


async def _connect_kraken(monkeypatch: pytest.MonkeyPatch) -> tuple[CcxtAdapter, Any]:
    adapter = await _CAPS.connected(monkeypatch, market=_CAPS.SPOT_MARKET)
    return adapter, None


def _seed_okx_open(exchange: Any) -> None:
    exchange.positions = [exchange.position_entry()]


def _seed_okx_flat(exchange: Any) -> None:
    exchange.positions = [exchange.position_entry(contracts="0")]


def _seed_bitget_open(exchange: Any) -> None:
    exchange.positions = [_BITGET.make_position()]


def _seed_bitget_flat(exchange: Any) -> None:
    exchange.positions = [_BITGET.make_position(contracts=0)]


def _seed_gate_open(exchange: Any) -> None:
    exchange.positions = [_GATE.make_position()]


def _seed_gate_flat(exchange: Any) -> None:
    exchange.positions = [_GATE.make_position(contracts=0)]


def _seed_bingx_open(exchange: Any) -> None:
    exchange.positions = [_BINGX.make_position()]


def _seed_bingx_flat(exchange: Any) -> None:
    exchange.positions = [_BINGX.make_position(contracts=0, side=None)]


def _seed_derive_open(exchange: Any) -> None:
    exchange.positions = [_DERIVE.make_position()]


def _seed_derive_flat(exchange: Any) -> None:
    exchange.positions = [_DERIVE.make_position(contracts=0)]


def _seed_deribit_open(exchange: Any) -> None:
    exchange.positions = [_DERIBIT.make_position()]


def _seed_deribit_flat(exchange: Any) -> None:
    exchange.positions = [_DERIBIT.make_position(direction="zero", size_currency=0.0, delta=0.0)]


def _seed_blofin_open(exchange: Any) -> None:
    exchange.positions = [_BLOFIN.make_position()]


def _seed_blofin_flat(exchange: Any) -> None:
    exchange.positions = [_BLOFIN.make_position(positions="0", contracts=0.0, side=None)]


def _seed_woofipro_open(exchange: Any) -> None:
    exchange.positions = [_WOOFI.make_position()]


def _seed_woofipro_flat(exchange: Any) -> None:
    exchange.positions = [_WOOFI.make_position(contracts=0.0, side=None)]


def _seed_grvt_open(exchange: Any) -> None:
    exchange.positions = [_GRVT.make_position()]


def _seed_grvt_flat(exchange: Any) -> None:
    exchange.positions = [_GRVT.make_position(size="0", contracts=0.0, side=None)]


def _grvt_protective_count(exchange: Any) -> int:
    return sum(1 for entry in exchange.open_orders.values() if _GRVT.is_protection(entry))


def _woofipro_protective_count(exchange: Any) -> int:
    return sum(1 for row in exchange.algo.values() if _WOOFI.is_protection(row))


def _bingx_protective_count(exchange: Any) -> int:
    return sum(1 for entry in exchange.live.values() if _BINGX.is_protection(entry))


def _derive_protective_count(exchange: Any) -> int:
    return sum(
        1
        for entry in (*exchange.live.values(), *exchange.triggers.values())
        if _DERIVE.is_protection(entry)
    )


def _deribit_protective_count(exchange: Any) -> int:
    return sum(1 for entry in exchange.live.values() if _DERIBIT.is_protection(entry))


def _gate_protective_count(exchange: Any) -> int:
    return sum(1 for entry in exchange.live.values() if _GATE.is_protection(entry))


def _okx_protective_count(exchange: Any) -> int:
    return len(exchange.protection)


def _bitget_protective_count(exchange: Any) -> int:
    count = 0
    for entry in exchange.live.values():
        info = entry.get("info")
        if isinstance(info, Mapping) and (info.get("planType") or info.get("type") == "tpsl"):
            count += 1
    return count


def _blofin_protective_count(exchange: Any) -> int:
    return sum(1 for entry in exchange.algo.values() if _BLOFIN.is_protection(entry))


PROTECTED_VENUES = (
    ProtectedVenue(
        name="okx-linear-swap",
        connect=_connect_okx,
        instrument=_OKX.BTC_USD_SWAP,
        position_id=_OKX.POSITION_ID,
        take_profit_price="51000",
        stop_loss_price="49000",
        seed_open=_seed_okx_open,
        seed_flat=_seed_okx_flat,
        protective_count=_okx_protective_count,
    ),
    ProtectedVenue(
        name="bitget-linear-swap",
        connect=_connect_bitget,
        instrument=_BITGET.BTC_USDT_SWAP,
        position_id="pos-1",
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_bitget_open,
        seed_flat=_seed_bitget_flat,
        protective_count=_bitget_protective_count,
    ),
    ProtectedVenue(
        name="gate-linear-swap",
        connect=_connect_gate,
        instrument=_GATE.BTC_USDT_SWAP,
        position_id=_GATE.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_gate_open,
        seed_flat=_seed_gate_flat,
        protective_count=_gate_protective_count,
    ),
    ProtectedVenue(
        name="bingx-linear-swap",
        connect=_connect_bingx,
        instrument=_BINGX.BTC_USDT_SWAP,
        position_id=_BINGX.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_bingx_open,
        seed_flat=_seed_bingx_flat,
        protective_count=_bingx_protective_count,
    ),
    ProtectedVenue(
        name="derive-linear-swap",
        connect=_connect_derive,
        instrument=_DERIVE.BTC_USDT_SWAP,
        position_id=_DERIVE.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_derive_open,
        seed_flat=_seed_derive_flat,
        protective_count=_derive_protective_count,
    ),
    ProtectedVenue(
        name="deribit-linear-swap",
        connect=_connect_deribit,
        instrument=_DERIBIT.BTC_USDC_SWAP,
        position_id=_DERIBIT.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_deribit_open,
        seed_flat=_seed_deribit_flat,
        protective_count=_deribit_protective_count,
    ),
    ProtectedVenue(
        name="blofin-linear-swap",
        connect=_connect_blofin,
        instrument=_BLOFIN.BTC_USDT_SWAP,
        position_id=_BLOFIN.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_blofin_open,
        seed_flat=_seed_blofin_flat,
        protective_count=_blofin_protective_count,
    ),
    ProtectedVenue(
        name="woofipro-linear-swap",
        connect=_connect_woofipro,
        instrument=_WOOFI.BTC_USDC_SWAP,
        position_id=_WOOFI.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_woofipro_open,
        seed_flat=_seed_woofipro_flat,
        protective_count=_woofipro_protective_count,
    ),
    ProtectedVenue(
        name="grvt-linear-swap",
        connect=_connect_grvt,
        instrument=_GRVT.BTC_USDT_SWAP,
        position_id=_GRVT.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_grvt_open,
        seed_flat=_seed_grvt_flat,
        protective_count=_grvt_protective_count,
    ),
    ProtectedVenue(
        name="bitfinex-linear-swap",
        connect=_connect_bitfinex,
        instrument=_BITFINEX.BTC_USDT_SWAP,
        position_id=_BITFINEX.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_bitfinex_open,
        seed_flat=_seed_bitfinex_flat,
        protective_count=_bitfinex_protective_count,
    ),
    ProtectedVenue(
        name="nado-linear-swap",
        connect=_connect_nado,
        instrument=_NADO.BTC_USDT_SWAP,
        position_id=_NADO.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_nado_open,
        seed_flat=_seed_nado_flat,
        protective_count=_nado_protective_count,
    ),
    ProtectedVenue(
        name="aster-linear-swap",
        connect=_connect_aster,
        instrument=_ASTER.BTC_USDT_SWAP,
        position_id=_ASTER.POSITION_ID,
        take_profit_price="35000",
        stop_loss_price="28000",
        seed_open=_seed_aster_open,
        seed_flat=_seed_aster_flat,
        protective_count=_aster_protective_count,
    ),
)

ORDER_TYPE_VENUES = (
    OrderTypeVenue(name="kraken-spot", connect=_connect_kraken, instrument=KRAKEN_SPOT),
    OrderTypeVenue(
        name="okx-linear-swap",
        connect=lambda mp: _connect_okx(mp, frozenset()),
        instrument=_OKX.BTC_USD_SWAP,
    ),
    OrderTypeVenue(
        name="bitget-linear-swap",
        connect=lambda mp: _connect_bitget(mp, frozenset()),
        instrument=_BITGET.BTC_USDT_SWAP,
    ),
    OrderTypeVenue(
        name="gate-linear-swap",
        connect=lambda mp: _connect_gate(mp, frozenset()),
        instrument=_GATE.BTC_USDT_SWAP,
    ),
    OrderTypeVenue(
        name="bingx-linear-swap",
        connect=lambda mp: _connect_bingx(mp, frozenset()),
        instrument=_BINGX.BTC_USDT_SWAP,
    ),
    OrderTypeVenue(
        name="derive-linear-swap",
        connect=lambda mp: _connect_derive(mp, frozenset()),
        instrument=_DERIVE.BTC_USDT_SWAP,
    ),
    OrderTypeVenue(
        name="deribit-linear-swap",
        connect=lambda mp: _connect_deribit(mp, frozenset()),
        instrument=_DERIBIT.BTC_USDC_SWAP,
    ),
    OrderTypeVenue(
        name="blofin-linear-swap",
        connect=lambda mp: _connect_blofin(mp, frozenset()),
        instrument=_BLOFIN.BTC_USDT_SWAP,
    ),
    OrderTypeVenue(
        name="woofipro-linear-swap",
        connect=lambda mp: _connect_woofipro(mp, frozenset()),
        instrument=_WOOFI.BTC_USDC_SWAP,
    ),
    OrderTypeVenue(
        name="grvt-linear-swap",
        connect=lambda mp: _connect_grvt(mp, frozenset()),
        instrument=_GRVT.BTC_USDT_SWAP,
    ),
    OrderTypeVenue(
        name="bitfinex-linear-swap",
        connect=lambda mp: _connect_bitfinex(mp, frozenset()),
        instrument=_BITFINEX.BTC_USDT_SWAP,
    ),
    OrderTypeVenue(
        name="nado-linear-swap",
        connect=lambda mp: _connect_nado(mp, frozenset()),
        instrument=_NADO.BTC_USDT_SWAP,
    ),
    OrderTypeVenue(
        name="aster-linear-swap",
        connect=lambda mp: _connect_aster(mp, frozenset()),
        instrument=_ASTER.BTC_USDT_SWAP,
    ),
)


async def _assert_matrix_contract(
    protected: ProtectedVenue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    certified, venue = await protected.connect(monkeypatch, frozenset({PROTECTION}))
    protected.seed_open(venue)
    declared = certified.position_protection_capability(protected.instrument)
    matrix = certified.capability_matrix(protected.instrument)

    assert declared.supported is True
    assert matrix.supports(PROTECTION) is True
    assert matrix.order_types == certified.supported_order_types()
    await certified.disconnect()

    uncertified, venue = await protected.connect(monkeypatch, frozenset())
    protected.seed_open(venue)
    assert uncertified.position_protection_capability(protected.instrument).supported is True
    assert uncertified.capability_matrix(protected.instrument).supports(PROTECTION) is False
    await uncertified.disconnect()


async def _assert_protection_contract(
    protected: ProtectedVenue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, venue = await protected.connect(monkeypatch, frozenset())
    instrument = protected.instrument
    position_id = protected.position_id
    take_profit = TpSlAttachment(trigger_price=Decimal(protected.take_profit_price))
    stop_loss = TpSlAttachment(trigger_price=Decimal(protected.stop_loss_price))
    protected.seed_open(venue)

    assert await adapter.get_position_tpsl(instrument, position_id) == (None, None)

    await adapter.modify_position_tpsl(instrument, position_id, stop_loss=stop_loss)
    read = await adapter.get_position_tpsl(instrument, position_id)
    assert read is not None
    assert read[0] is None
    assert read[1] is not None and read[1].trigger_price == stop_loss.trigger_price

    await adapter.modify_position_tpsl(instrument, position_id, take_profit=take_profit)
    read = await adapter.get_position_tpsl(instrument, position_id)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == take_profit.trigger_price
    assert read[1] is not None and read[1].trigger_price == stop_loss.trigger_price
    assert await adapter.fetch_open_orders() == {}
    assert protected.protective_count(venue) > 0

    await adapter.clear_position_tpsl(instrument, position_id, stop_loss=True)
    read = await adapter.get_position_tpsl(instrument, position_id)
    assert read is not None
    assert read[0] is not None and read[0].trigger_price == take_profit.trigger_price
    assert read[1] is None

    await adapter.clear_position_tpsl(instrument, position_id, take_profit=True)
    assert await adapter.get_position_tpsl(instrument, position_id) == (None, None)
    assert protected.protective_count(venue) == 0

    await adapter.modify_position_tpsl(instrument, position_id, stop_loss=stop_loss)
    protected.seed_flat(venue)
    await adapter.clear_position_tpsl(instrument, position_id, stop_loss=True)
    assert protected.protective_count(venue) == 0
    assert await adapter.get_position_tpsl(instrument, position_id) is None

    await adapter.disconnect()


@pytest.mark.parametrize("protected", PROTECTED_VENUES, ids=lambda case: case.name)
async def test_matrix_contract(
    protected: ProtectedVenue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _assert_matrix_contract(protected, monkeypatch)


@pytest.mark.parametrize("protected", PROTECTED_VENUES, ids=lambda case: case.name)
async def test_protection_contract_for_venue(
    protected: ProtectedVenue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _assert_protection_contract(protected, monkeypatch)


@pytest.mark.parametrize("venue", ORDER_TYPE_VENUES, ids=lambda case: case.name)
async def test_declared_order_types_drive_the_matrix(
    venue: OrderTypeVenue,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await venue.connect(monkeypatch)

    declared = adapter._behavior.declared_order_types()
    assert adapter.supported_order_types() == declared
    assert adapter.capability_matrix(venue.instrument).order_types == declared
    await adapter.disconnect()
