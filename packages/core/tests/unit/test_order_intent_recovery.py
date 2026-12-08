"""Ambiguous submission and restart recovery tests (core order intent)."""

from __future__ import annotations

import contextlib
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from unified_trading_execution.adapter import Adapter
from unified_trading_execution.engine import Engine
from unified_trading_execution.errors import OrderSubmissionUnresolvedError
from unified_trading_execution.events import (
    EventBus,
    HaltClearedEvent,
    HaltEnteredEvent,
)
from unified_trading_execution.state import UNRESOLVED_ORDER_SUBMISSION_REASON
from unified_trading_execution.state.store import SQLiteStateStore
from unified_trading_execution.testing import MockAdapter
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument, InstrumentSpec
from unified_trading_execution.types.order import (
    OrderRecord,
    OrderRecoveryContext,
    OrderResolution,
    OrderResolutionKind,
    OrderResult,
    OrderSubmissionIntent,
    OrderSubmissionState,
    UnifiedOrder,
)


def _utcnow() -> datetime:
    return datetime.now(tz=UTC)


def _instrument() -> Instrument:
    return Instrument(
        symbol="BTC",
        quote_currency="USDT",
        asset_class=AssetClass.SPOT,
        exchange=None,
        currency=None,
        expiry=None,
        strike=None,
        option_right=None,
        multiplier=None,
    )


def _spec() -> InstrumentSpec:
    return InstrumentSpec(
        tick_size=Decimal("0.01"),
        lot_size=Decimal("0.001"),
        min_qty=Decimal("0.001"),
        max_qty=Decimal("100"),
        min_notional=Decimal("10"),
        price_precision=2,
        qty_precision=3,
    )


def _order(**kwargs: object) -> UnifiedOrder:
    defaults: dict[str, object] = {
        "instrument": _instrument(),
        "order_type": OrderType.LIMIT,
        "side": OrderSide.BUY,
        "quantity": Decimal("1"),
        "time_in_force": TimeInForce.GTC,
        "price": Decimal("50000"),
    }
    defaults.update(kwargs)
    return UnifiedOrder(**defaults)  # type: ignore[arg-type]


def _result(client_order_id: str) -> OrderResult:
    now = _utcnow()
    return OrderResult(
        client_order_id=client_order_id,
        platform_order_id=f"pf-{client_order_id}",
        status=OrderStatus.OPEN,
        filled_quantity=Decimal("0"),
        average_fill_price=None,
        created_at=now,
        updated_at=now,
    )


def _record(client_order_id: str) -> OrderRecord:
    now = _utcnow()
    return OrderRecord(
        instrument=_instrument(),
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        quantity=Decimal("1"),
        time_in_force=TimeInForce.GTC,
        client_order_id=client_order_id,
        price=Decimal("50000"),
        stop_price=None,
        reduce_only=False,
        client_tag=None,
        take_profit=None,
        stop_loss=None,
        platform_order_id=f"pf-{client_order_id}",
        status=OrderStatus.OPEN,
        filled_quantity=Decimal("0"),
        average_fill_price=None,
        correlation_id=f"corr-{client_order_id}",
        created_at=now,
        updated_at=now,
        expire_at=None,
    )


def _intent(
    client_order_id: str,
    *,
    state: OrderSubmissionState = OrderSubmissionState.DISPATCHED,
) -> OrderSubmissionIntent:
    now = _utcnow()
    return OrderSubmissionIntent(
        client_order_id=client_order_id,
        correlation_id=f"corr-{client_order_id}",
        instrument=_instrument(),
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        quantity=Decimal("1"),
        time_in_force=TimeInForce.GTC,
        price=Decimal("50000"),
        stop_price=None,
        reduce_only=False,
        client_tag=None,
        take_profit=None,
        stop_loss=None,
        expire_at=None,
        state=state,
        submitted_at=now,
        updated_at=now,
    )


def _ref_price(instrument: Instrument) -> Decimal | None:
    return Decimal("50000")


class _AbsentAdapter(MockAdapter):
    """Venue that can certify a complete lookup and prove absence."""

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="venue confirms no such order",
        )


@pytest.fixture
def event_bus() -> EventBus:
    return EventBus()


@pytest.fixture
def adapter(event_bus: EventBus) -> MockAdapter:
    mock = MockAdapter(event_bus=event_bus)
    mock.add_instrument_spec(_instrument(), _spec())
    return mock


@pytest.fixture
async def engine(adapter: MockAdapter, event_bus: EventBus) -> Engine:
    eng = Engine(
        adapter=adapter,
        state_store=SQLiteStateStore(":memory:"),
        event_bus=event_bus,
        get_reference_price=_ref_price,
        reconcile_interval_seconds=None,
    )
    await eng.connect()
    yield eng
    with contextlib.suppress(Exception):
        await eng.ashutdown()


async def _connect_with_intents(
    db_path: str,
    intents: list[OrderSubmissionIntent],
    adapter: MockAdapter,
    event_bus: EventBus,
) -> Engine:
    # A file backed store survives Engine.connect re-initialising it; an
    # in-memory store would be discarded when connect opens a new connection.
    store = SQLiteStateStore(db_path)
    await store.initialize()
    for intent in intents:
        await store.upsert_order_submission_intent(intent)
    eng = Engine(
        adapter=adapter,
        state_store=store,
        event_bus=event_bus,
        get_reference_price=_ref_price,
        reconcile_interval_seconds=None,
    )
    await eng.connect()
    return eng


class TestAmbiguousSubmission:
    async def test_found_after_timeout_is_persisted_and_resolved(
        self, engine: Engine, adapter: MockAdapter
    ) -> None:
        adapter.queue_place_order_response(TimeoutError())
        adapter.queue_get_order_response(_result("cid-found"))

        result = await engine.place_order(_order(client_order_id="cid-found"))

        assert result.client_order_id == "cid-found"
        assert await engine._store.get_order("cid-found") is not None
        intent = await engine._store.get_order_submission_intent("cid-found")
        assert intent is not None
        assert intent.state is OrderSubmissionState.RESOLVED
        assert not engine._halt_machine.is_halted(_instrument())

    async def test_indeterminate_timeout_halts_and_raises(
        self, engine: Engine, adapter: MockAdapter
    ) -> None:
        adapter.queue_place_order_response(TimeoutError())
        adapter.queue_get_order_response(None)

        with pytest.raises(OrderSubmissionUnresolvedError):
            await engine.place_order(_order(client_order_id="cid-unknown"))

        assert (
            engine._halt_machine.halt_reason("instrument", _instrument())
            == UNRESOLVED_ORDER_SUBMISSION_REASON
        )
        intent = await engine._store.get_order_submission_intent("cid-unknown")
        assert intent is not None
        assert intent.state is OrderSubmissionState.UNKNOWN

    async def test_authoritative_absence_propagates_without_halt(self, event_bus: EventBus) -> None:
        adapter = _AbsentAdapter(event_bus=event_bus)
        adapter.add_instrument_spec(_instrument(), _spec())
        engine = Engine(
            adapter=adapter,
            state_store=SQLiteStateStore(":memory:"),
            event_bus=event_bus,
            get_reference_price=_ref_price,
            reconcile_interval_seconds=None,
        )
        await engine.connect()
        try:
            adapter.queue_place_order_response(TimeoutError())

            with pytest.raises(TimeoutError):
                await engine.place_order(_order(client_order_id="cid-absent"))

            assert not engine._halt_machine.is_halted(_instrument())
            intent = await engine._store.get_order_submission_intent("cid-absent")
            assert intent is not None
            assert intent.state is OrderSubmissionState.RESOLVED
            assert await engine._store.get_order("cid-absent") is None
        finally:
            await engine.ashutdown()

    async def test_reduce_only_order_allowed_while_unresolved(
        self, engine: Engine, adapter: MockAdapter
    ) -> None:
        adapter.queue_place_order_response(TimeoutError())
        adapter.queue_get_order_response(None)
        with pytest.raises(OrderSubmissionUnresolvedError):
            await engine.place_order(_order(client_order_id="cid-blocked"))

        reduce_only = await engine.place_order(
            _order(client_order_id="cid-close", reduce_only=True)
        )
        assert reduce_only.client_order_id == "cid-close"

    async def test_clean_reconcile_does_not_clear_unresolved_halt(
        self, engine: Engine, adapter: MockAdapter
    ) -> None:
        adapter.queue_place_order_response(TimeoutError())
        adapter.queue_get_order_response(None)
        with pytest.raises(OrderSubmissionUnresolvedError):
            await engine.place_order(_order(client_order_id="cid-stuck"))

        await engine.reconcile()

        assert engine._halt_machine.is_halted(_instrument())

    async def test_resolution_on_later_reconcile_clears_halt(
        self, engine: Engine, adapter: MockAdapter, event_bus: EventBus
    ) -> None:
        cleared: list[HaltClearedEvent] = []
        event_bus.subscribe(HaltClearedEvent, cleared.append)
        adapter.queue_place_order_response(TimeoutError())
        adapter.queue_get_order_response(None)
        with pytest.raises(OrderSubmissionUnresolvedError):
            await engine.place_order(_order(client_order_id="cid-later"))
        assert engine._halt_machine.is_halted(_instrument())

        adapter.seed_order(_record("cid-later"))
        await engine.reconcile()

        assert not engine._halt_machine.is_halted(_instrument())
        assert any(e.instrument == _instrument() for e in cleared)
        assert await engine._store.get_order("cid-later") is not None
        intent = await engine._store.get_order_submission_intent("cid-later")
        assert intent is not None
        assert intent.state is OrderSubmissionState.RESOLVED


class TestRestartRecovery:
    async def test_dispatched_intent_found_on_connect(
        self, tmp_path, adapter: MockAdapter, event_bus: EventBus
    ) -> None:
        adapter.seed_order(_record("cid-restart-found"))

        engine = await _connect_with_intents(
            str(tmp_path / "found.db"), [_intent("cid-restart-found")], adapter, event_bus
        )
        try:
            assert await engine._store.get_order("cid-restart-found") is not None
            intent = await engine._store.get_order_submission_intent("cid-restart-found")
            assert intent is not None
            assert intent.state is OrderSubmissionState.RESOLVED
            assert not engine._halt_machine.is_halted(_instrument())
        finally:
            await engine.ashutdown()

    async def test_dispatched_indeterminate_halts_on_connect(
        self, tmp_path, adapter: MockAdapter, event_bus: EventBus
    ) -> None:
        entered: list[HaltEnteredEvent] = []
        event_bus.subscribe(HaltEnteredEvent, entered.append)
        adapter.queue_get_order_response(None)

        engine = await _connect_with_intents(
            str(tmp_path / "unknown.db"), [_intent("cid-restart-unknown")], adapter, event_bus
        )
        try:
            assert (
                engine._halt_machine.halt_reason("instrument", _instrument())
                == UNRESOLVED_ORDER_SUBMISSION_REASON
            )
            assert any(e.reason == UNRESOLVED_ORDER_SUBMISSION_REASON for e in entered)
            intent = await engine._store.get_order_submission_intent("cid-restart-unknown")
            assert intent is not None
            assert intent.state is OrderSubmissionState.UNKNOWN
        finally:
            await engine.ashutdown()

    async def test_prepared_intent_is_rejected_without_halt_on_connect(
        self, tmp_path, adapter: MockAdapter, event_bus: EventBus
    ) -> None:
        engine = await _connect_with_intents(
            str(tmp_path / "prepared.db"),
            [_intent("cid-prepared", state=OrderSubmissionState.PREPARED)],
            adapter,
            event_bus,
        )
        try:
            assert not engine._halt_machine.is_halted(_instrument())
            intent = await engine._store.get_order_submission_intent("cid-prepared")
            assert intent is not None
            assert intent.state is OrderSubmissionState.REJECTED
        finally:
            await engine.ashutdown()

    def test_default_recovery_is_on_the_adapter_contract(self) -> None:
        # MockAdapter does not override the new methods; every existing adapter
        # stays callable through the defaults with no source change.
        assert "recover_order" not in MockAdapter.__dict__
        assert Adapter.recover_order is not None
