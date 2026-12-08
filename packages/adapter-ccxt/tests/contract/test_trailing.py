"""Contract tests: CCXT routing rejects trailing it cannot safely serve.

No reviewed profile proves a native position scoped trail, and no profile
proves position protection, so synthetic trailing is unavailable too. These
tests drive the real core router with the adapter's own capability answer and
prove an unsupported request fails before any trailing state is written.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, ClassVar

import ccxt.async_support as ccxt_async
import pytest

from unified_trading_execution.ccxt.adapter import CcxtAdapter
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.errors import TrailingNotSupportedError
from unified_trading_execution.events import EventBus
from unified_trading_execution.state.halt import HaltStateMachine
from unified_trading_execution.state.store import SQLiteStateStore
from unified_trading_execution.trailing.manager import TrailingManager, resolve_routing
from unified_trading_execution.trailing.types import (
    NativeTrailingRequest,
    TrailingBasis,
    TrailingMode,
    TrailingOffsetType,
    TrailingRequest,
    TrailingSpec,
)
from unified_trading_execution.types.enums import AssetClass, OrderSide
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.position import Position

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)

BTC_USD_SPOT = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.SPOT,
    platform_symbol="BTC/USD",
)
BTC_USD_SWAP = Instrument(
    symbol="BTC",
    quote_currency="USD",
    asset_class=AssetClass.FUTURES,
    currency="USD",
    multiplier=1,
    platform_symbol="BTC/USD:USD",
)

SPOT_MARKET: dict[str, Any] = {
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
    "precision": {"amount": 1e-08, "price": 0.1},
    "limits": {"amount": {"min": 6e-05, "max": None}, "price": {"min": None, "max": None}},
}

SWAP_MARKET: dict[str, Any] = {
    "id": "PF_XBTUSD",
    "symbol": "BTC/USD:USD",
    "base": "BTC",
    "quote": "USD",
    "settle": "USD",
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
    "precision": {"amount": 0.001, "price": 0.5},
    "limits": {"amount": {"min": 0.001, "max": None}, "price": {"min": None, "max": None}},
}

ALL_CAPABILITIES = frozenset(ProfileCapability)


class FakeExchange:
    urls: ClassVar[dict[str, Any]] = {
        "api": "https://api.example",
        "test": "https://test.example",
    }
    rateLimit = 1000

    def __init__(self, parameters: dict[str, Any], market: dict[str, Any]) -> None:
        self.parameters = dict(parameters)
        self.markets = {market["symbol"]: dict(market)}
        self.precisionMode = 4
        self.timeframes: dict[str, object] | None = {"1m": "1m"}
        self.calls: list[tuple[Any, ...]] = []

    async def load_markets(self) -> None:
        pass

    async def close(self) -> None:
        pass


def install(monkeypatch: pytest.MonkeyPatch, market: dict[str, Any]) -> list[FakeExchange]:
    instances: list[FakeExchange] = []

    def factory(parameters: dict[str, Any]) -> FakeExchange:
        instance = FakeExchange(parameters, market)
        instances.append(instance)
        return instance

    # These tests certify every capability, including STREAMS, so the adapter
    # builds from ``ccxt.pro``; the fake exposes no watch methods, which keeps
    # the stream capability unavailable without touching the vendor classes.
    import ccxt.pro as ccxt_pro

    monkeypatch.setattr(ccxt_async, "kraken", factory)
    monkeypatch.setattr(ccxt_pro, "kraken", factory)
    return instances


async def connected(
    monkeypatch: pytest.MonkeyPatch,
    market: dict[str, Any],
    *,
    market_type: CcxtMarketType,
    subtype: str | None = None,
) -> tuple[CcxtAdapter, FakeExchange]:
    instances = install(monkeypatch, market)
    key = ExchangeProfileKey("kraken", market_type, subtype)
    registry = CcxtProfileRegistry(
        (
            ProfileCertification(
                key=key,
                status=CertificationStatus.MOCK_TESTED,
                capabilities=ALL_CAPABILITIES,
            ),
        )
    )
    adapter = CcxtAdapter(
        CcxtConfig("kraken", market_type=market_type, subtype=subtype),
        profile_registry=registry,
    )
    await adapter.connect()
    return adapter, instances[0]


def spec() -> TrailingSpec:
    return TrailingSpec(offset_type=TrailingOffsetType.PRICE, offset=Decimal("100"))


def native_request(instrument: Instrument) -> NativeTrailingRequest:
    return NativeTrailingRequest(
        instrument=instrument,
        position_id="L1",
        side=OrderSide.BUY,
        quantity=Decimal("1"),
        offset=Decimal("100"),
        offset_type=TrailingOffsetType.PRICE,
        basis=TrailingBasis.LAST,
        activation_price=None,
        client_id="trailing-1",
    )


async def test_auto_routing_names_both_missing_modes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(monkeypatch, SPOT_MARKET, market_type=CcxtMarketType.SPOT)

    with pytest.raises(TrailingNotSupportedError) as excinfo:
        resolve_routing(
            TrailingRequest(BTC_USD_SPOT, spec()),
            protection=adapter.position_protection_capability(BTC_USD_SPOT),
            native=adapter.trailing_capability(BTC_USD_SPOT),
            market_data=adapter.market_data_capability(BTC_USD_SPOT),
        )

    message = str(excinfo.value)
    assert "no trailing mode can express this request" in message
    assert "native (native trailing)" in message
    assert "synthetic (position protection)" in message


async def test_named_modes_reject_independently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(
        monkeypatch, SWAP_MARKET, market_type=CcxtMarketType.SWAP, subtype="linear"
    )
    capabilities = {
        "protection": adapter.position_protection_capability(BTC_USD_SWAP),
        "native": adapter.trailing_capability(BTC_USD_SWAP),
        "market_data": adapter.market_data_capability(BTC_USD_SWAP),
    }

    with pytest.raises(
        TrailingNotSupportedError, match=r"native trailing cannot express.*native trailing"
    ):
        resolve_routing(
            TrailingRequest(BTC_USD_SWAP, spec(), mode=TrailingMode.NATIVE),
            **capabilities,
        )

    with pytest.raises(
        TrailingNotSupportedError,
        match=r"synthetic trailing cannot express.*position protection",
    ):
        resolve_routing(
            TrailingRequest(BTC_USD_SWAP, spec(), mode=TrailingMode.SYNTHETIC),
            **capabilities,
        )


async def test_unsamplable_basis_fails_before_mode_selection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, _ = await connected(monkeypatch, SPOT_MARKET, market_type=CcxtMarketType.SPOT)

    with pytest.raises(TrailingNotSupportedError, match="cannot be sampled"):
        resolve_routing(
            TrailingRequest(
                BTC_USD_SPOT,
                TrailingSpec(
                    offset_type=TrailingOffsetType.PRICE,
                    offset=Decimal("100"),
                    basis=TrailingBasis.MARK,
                ),
            ),
            protection=adapter.position_protection_capability(BTC_USD_SPOT),
            native=adapter.trailing_capability(BTC_USD_SPOT),
            market_data=adapter.market_data_capability(BTC_USD_SPOT),
        )


async def test_native_operations_are_explicitly_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(
        monkeypatch, SWAP_MARKET, market_type=CcxtMarketType.SWAP, subtype="linear"
    )

    with pytest.raises(NotImplementedError, match="native trailing"):
        await adapter.place_trailing_stop(native_request(BTC_USD_SWAP))
    with pytest.raises(NotImplementedError, match="native trailing"):
        await adapter.cancel_trailing_stop("native-1", BTC_USD_SWAP)
    with pytest.raises(NotImplementedError, match="native trailing"):
        await adapter.get_trailing_stop("native-1", BTC_USD_SWAP)
    with pytest.raises(NotImplementedError, match="native trailing"):
        await adapter.get_position_trailing_stop(BTC_USD_SWAP, "L1")

    assert exchange.calls == []


async def test_attach_rejects_before_writing_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter, exchange = await connected(
        monkeypatch, SWAP_MARKET, market_type=CcxtMarketType.SWAP, subtype="linear"
    )
    store = SQLiteStateStore(":memory:")
    await store.initialize()
    try:
        await store.upsert_position(
            Position(
                instrument=BTC_USD_SWAP,
                quantity=Decimal("1"),
                average_entry_price=Decimal("50000"),
                updated_at=NOW,
                position_id="L1",
                opened_at=NOW,
            )
        )

        async def reserve_rate_limit() -> bool:
            return True

        manager = TrailingManager(
            adapter,
            store,
            halt_machine=HaltStateMachine(),
            reserve_rate_limit=reserve_rate_limit,
            event_bus=EventBus(),
        )

        with pytest.raises(TrailingNotSupportedError):
            await manager.attach(TrailingRequest(BTC_USD_SWAP, spec()))

        assert await store.list_trailing_states() == []
        assert exchange.calls == []
    finally:
        await store.close()
