"""Contract tests: CCXT position data identifies one trailing episode.

The generic trailing manager distinguishes a closed and reopened position from
the original episode using the venue ``position_id`` and ``opened_at`` supplied
by the adapter. These tests translate raw CCXT position entries through
``parse_position`` and drive the real manager, proving the adapter never
fabricates identity evidence and that a profile without a stable leg id cannot
attach trailing.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import count

import pytest
import pytest_asyncio

from unified_trading_execution.adapter import (
    MarketDataCapability,
    PositionProtectionCapability,
    TrailingCapability,
)
from unified_trading_execution.ccxt.positions import parse_position
from unified_trading_execution.errors import TrailingStateError
from unified_trading_execution.events import EventBus
from unified_trading_execution.state.halt import HaltStateMachine
from unified_trading_execution.state.store import SQLiteStateStore, StateStore
from unified_trading_execution.testing import MockAdapter
from unified_trading_execution.trailing.manager import TrailingManager, resolve_position_leg
from unified_trading_execution.trailing.types import (
    TrailingBasis,
    TrailingMode,
    TrailingOffsetType,
    TrailingPhase,
    TrailingRequest,
    TrailingSpec,
)
from unified_trading_execution.types.enums import AssetClass, OrderSide
from unified_trading_execution.types.instrument import Instrument, InstrumentSpec
from unified_trading_execution.types.market_data import Ticker
from unified_trading_execution.types.position import Position

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
IDS = count(1)

INSTRUMENT = Instrument(
    symbol="BTC",
    quote_currency="USDT",
    asset_class=AssetClass.FUTURES,
    currency="USDT",
    multiplier=1,
    platform_symbol="BTC/USDT:USDT",
)

INSTRUMENT_SPEC = InstrumentSpec(
    tick_size=Decimal("0.01"),
    lot_size=Decimal("0.001"),
    min_qty=Decimal("0.001"),
    max_qty=Decimal("1000"),
    min_notional=Decimal("1"),
    price_precision=2,
    qty_precision=3,
)

PROTECTION = PositionProtectionCapability(
    supported=True,
    can_set_stop=True,
    can_set_take_profit=True,
    can_clear_stop=True,
    can_clear_take_profit=True,
    preserves_unmentioned_side=True,
    trigger_bases=frozenset({TrailingBasis.LAST}),
    min_reprice_interval_seconds=0.0,
    reprice_gap=False,
)

NATIVE = TrailingCapability(
    supported=False,
    offset_types=frozenset(),
    bases=frozenset(),
    activations=frozenset(),
    supports_step=False,
    supports_initial_stop=False,
    supports_take_profit=False,
    position_scoped=True,
    min_reprice_interval_seconds=0.0,
)

MARKET = MarketDataCapability(
    ticker_bases=frozenset({TrailingBasis.LAST}),
    min_ticker_interval_seconds=0.0,
    candle_timeframes=frozenset(),
    streaming_ticker=False,
)


def ccxt_position(**overrides: object) -> Position:
    entry: dict[str, object] = {
        "id": "L1",
        "symbol": "BTC/USDT:USDT",
        "contracts": "1",
        "contractSize": "1",
        "side": "long",
        "entryPrice": "50000",
        "timestamp": int(NOW.timestamp() * 1000),
        "lastUpdateTimestamp": int(NOW.timestamp() * 1000),
    }
    entry.update(overrides)
    return parse_position(entry, instrument=INSTRUMENT, fallback_time=NOW)


def trailing_spec() -> TrailingSpec:
    return TrailingSpec(offset_type=TrailingOffsetType.PRICE, offset=Decimal("100"))


class EpisodeAdapter(MockAdapter):
    """MockAdapter declaring the capabilities a synthetic trailing attach needs."""

    def __init__(self, *, event_bus: EventBus) -> None:
        super().__init__(event_bus=event_bus)

    def position_protection_capability(
        self, instrument: Instrument
    ) -> PositionProtectionCapability:
        return PROTECTION

    def trailing_capability(self, instrument: Instrument) -> TrailingCapability:
        return NATIVE

    def market_data_capability(self, instrument: Instrument) -> MarketDataCapability:
        return MARKET


async def make_manager(
    store: StateStore,
) -> tuple[TrailingManager, EpisodeAdapter]:
    bus = EventBus()
    adapter = EpisodeAdapter(event_bus=bus)
    await adapter.connect()
    for position in await store.get_positions(INSTRUMENT):
        adapter.seed_position(position)
        adapter.set_ticker(INSTRUMENT, Ticker(last=position.average_entry_price))
    adapter.add_instrument_spec(INSTRUMENT, INSTRUMENT_SPEC)

    async def reserve_rate_limit() -> bool:
        return True

    manager = TrailingManager(
        adapter,
        store,
        halt_machine=HaltStateMachine(),
        reserve_rate_limit=reserve_rate_limit,
        event_bus=bus,
        id_factory=lambda: f"id-{next(IDS)}",
        clock=lambda: NOW,
    )
    return manager, adapter


@pytest_asyncio.fixture
async def store():
    state_store = SQLiteStateStore(":memory:")
    await state_store.initialize()
    yield state_store
    await state_store.close()


async def test_attach_records_the_venue_episode_identity(store) -> None:
    position = ccxt_position()
    assert position.position_id == "L1"
    await store.upsert_position(position)
    manager, _ = await make_manager(store)

    state = await manager.attach(TrailingRequest(INSTRUMENT, trailing_spec()))

    assert state.mode is TrailingMode.SYNTHETIC
    assert state.phase is TrailingPhase.ARMED
    assert state.position_id == "L1"
    assert state.position_opened_at == NOW
    assert state.side is OrderSide.BUY


async def test_same_side_reopen_with_a_new_open_time_is_replaced(store) -> None:
    await store.upsert_position(ccxt_position())
    first, _ = await make_manager(store)
    state = await first.attach(TrailingRequest(INSTRUMENT, trailing_spec()))

    second, _ = await make_manager(store)
    reopened = ccxt_position(
        timestamp=int((NOW + timedelta(hours=1)).timestamp() * 1000),
        lastUpdateTimestamp=int((NOW + timedelta(hours=1)).timestamp() * 1000),
    )
    await second.rehydrate(positions=[reopened])

    restored = await second.get(state.trailing_id)
    assert restored is not None
    assert restored.phase is TrailingPhase.DEGRADED
    assert restored.last_error == "position_replaced"


async def test_same_side_reopen_with_a_new_venue_id_fails_closed(store) -> None:
    await store.upsert_position(ccxt_position())
    first, _ = await make_manager(store)
    state = await first.attach(TrailingRequest(INSTRUMENT, trailing_spec()))

    second, _ = await make_manager(store)
    reopened = ccxt_position(id="L2")
    await second.rehydrate(positions=[reopened])

    restored = await second.get(state.trailing_id)
    assert restored is not None
    assert restored.phase is TrailingPhase.DEGRADED
    assert restored.last_error == "position_dataset_inconsistent"


async def test_restart_with_the_same_episode_resumes(store) -> None:
    await store.upsert_position(ccxt_position())
    first, _ = await make_manager(store)
    state = await first.attach(TrailingRequest(INSTRUMENT, trailing_spec()))

    second, _ = await make_manager(store)
    await second.rehydrate()

    restored = await second.get(state.trailing_id)
    assert restored is not None
    assert restored.phase is TrailingPhase.ARMED
    assert restored.position_id == "L1"
    assert restored.position_opened_at == NOW


async def test_missing_open_time_leaves_identity_unverified(store) -> None:
    await store.upsert_position(ccxt_position())
    first, _ = await make_manager(store)
    state = await first.attach(TrailingRequest(INSTRUMENT, trailing_spec()))

    second, _ = await make_manager(store)
    no_time = ccxt_position(timestamp=None, lastUpdateTimestamp=None)
    assert no_time.opened_at is None
    await second.rehydrate(positions=[no_time])

    restored = await second.get(state.trailing_id)
    assert restored is not None
    assert restored.phase is TrailingPhase.DEGRADED
    assert restored.last_error == "position_identity_unverified"


async def test_two_hedge_legs_need_an_explicit_position_id(store) -> None:
    long_leg = ccxt_position(id="L1", side="long")
    short_leg = ccxt_position(id="S1", side="short")
    await store.upsert_position(long_leg)
    await store.upsert_position(short_leg)
    manager, _ = await make_manager(store)

    with pytest.raises(TrailingStateError, match="pass position_id"):
        await manager.attach(TrailingRequest(INSTRUMENT, trailing_spec()))

    state = await manager.attach(TrailingRequest(INSTRUMENT, trailing_spec(), position_id="S1"))

    assert state.position_id == "S1"
    assert state.side is OrderSide.SELL


async def test_leg_without_a_venue_position_id_cannot_attach(store) -> None:
    position = ccxt_position(id="")
    assert position.position_id is None

    with pytest.raises(ValueError, match="position_id is required"):
        await store.upsert_position(position)

    with pytest.raises(TrailingStateError, match="position_id"):
        resolve_position_leg([position], INSTRUMENT, None)
