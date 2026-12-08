"""Durable order submission intent persistence tests."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from unified_trading_execution.state.store import SQLiteStateStore
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderSide,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    OrderSubmissionIntent,
    OrderSubmissionState,
    TpSlAttachment,
)


def _utcnow() -> datetime:
    return datetime.now(tz=UTC)


def _instrument() -> Instrument:
    return Instrument(
        symbol="BTC",
        quote_currency="USDT",
        asset_class=AssetClass.SPOT,
        exchange="kraken",
        platform_symbol="BTC/USDT",
    )


def _intent(
    client_order_id: str = "cid-1",
    *,
    state: OrderSubmissionState = OrderSubmissionState.PREPARED,
) -> OrderSubmissionIntent:
    now = _utcnow()
    return OrderSubmissionIntent(
        client_order_id=client_order_id,
        correlation_id=f"corr-{client_order_id}",
        instrument=_instrument(),
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        quantity=Decimal("0.25"),
        time_in_force=TimeInForce.GTC,
        price=Decimal("50000.5"),
        stop_price=None,
        reduce_only=False,
        client_tag="tag",
        take_profit=TpSlAttachment(trigger_price=Decimal("60000")),
        stop_loss=TpSlAttachment(trigger_price=Decimal("40000"), limit_price=Decimal("39999")),
        expire_at=None,
        state=state,
        submitted_at=now,
        updated_at=now,
    )


@pytest.fixture
async def store(tmp_path: Path):
    db = SQLiteStateStore(str(tmp_path / "state.db"))
    await db.initialize()
    yield db
    await db.close()


async def test_round_trip_preserves_every_field(store: SQLiteStateStore) -> None:
    intent = _intent()
    await store.upsert_order_submission_intent(intent)

    assert await store.get_order_submission_intent(intent.client_order_id) == intent


async def test_upsert_advances_state_in_place(store: SQLiteStateStore) -> None:
    intent = _intent()
    await store.upsert_order_submission_intent(intent)

    dispatched = replace(intent, state=OrderSubmissionState.DISPATCHED)
    await store.upsert_order_submission_intent(dispatched)

    loaded = await store.get_order_submission_intent(intent.client_order_id)
    assert loaded is not None
    assert loaded.state is OrderSubmissionState.DISPATCHED


async def test_unresolved_query_excludes_terminal_states(store: SQLiteStateStore) -> None:
    for cid, state in (
        ("prepared", OrderSubmissionState.PREPARED),
        ("dispatched", OrderSubmissionState.DISPATCHED),
        ("unknown", OrderSubmissionState.UNKNOWN),
        ("resolved", OrderSubmissionState.RESOLVED),
        ("rejected", OrderSubmissionState.REJECTED),
    ):
        await store.upsert_order_submission_intent(_intent(cid, state=state))

    unresolved = await store.get_unresolved_order_submission_intents()

    assert {i.client_order_id for i in unresolved} == {"prepared", "dispatched", "unknown"}


async def test_absence_is_persisted_not_deleted(store: SQLiteStateStore) -> None:
    intent = _intent(state=OrderSubmissionState.UNKNOWN)
    await store.upsert_order_submission_intent(intent)

    resolved = replace(
        intent,
        state=OrderSubmissionState.RESOLVED,
        detail="venue confirms no such order",
    )
    await store.upsert_order_submission_intent(resolved)

    loaded = await store.get_order_submission_intent(intent.client_order_id)
    assert loaded is not None
    assert loaded.state is OrderSubmissionState.RESOLVED
    assert loaded.detail == "venue confirms no such order"


async def test_intent_survives_store_restart(tmp_path: Path) -> None:
    db_path = str(tmp_path / "durable.db")
    intent = _intent(state=OrderSubmissionState.DISPATCHED)

    first = SQLiteStateStore(db_path)
    await first.initialize()
    await first.upsert_order_submission_intent(intent)
    await first.close()

    second = SQLiteStateStore(db_path)
    await second.initialize()
    try:
        assert await second.get_order_submission_intent(intent.client_order_id) == intent
        assert [
            i.client_order_id for i in await second.get_unresolved_order_submission_intents()
        ] == [intent.client_order_id]
    finally:
        await second.close()
