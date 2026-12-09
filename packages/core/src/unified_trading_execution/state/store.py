"""StateStore ABC and SQLite implementation — Sections 6.2, 17.11."""

from __future__ import annotations

import asyncio
import json
import os
from abc import ABC, abstractmethod
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import aiosqlite

from unified_trading_execution.errors import StateStoreOwnershipError
from unified_trading_execution.events import (
    AuditEvent,
    HaltEvent,
    ReconciliationEvent,
    ReconciliationMismatch,
)
from unified_trading_execution.trailing.types import (
    CandleTimeframe,
    ProtectionLevel,
    ProtectionLevelType,
    TrailingActivation,
    TrailingBasis,
    TrailingMode,
    TrailingOffsetType,
    TrailingPhase,
    TrailingSpec,
    TrailingState,
)
from unified_trading_execution.types.enums import (
    LIVE_ORDER_STATUSES,
    AssetClass,
    FillEntry,
    FillReason,
    OptionRight,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    FillRecord,
    OrderRecord,
    OrderSubmissionIntent,
    OrderSubmissionState,
    TpSlAttachment,
)
from unified_trading_execution.types.position import Balance, Position

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"

# Key under which the reconciliation "clean through" watermark is persisted in
# the ``reconciliation_state`` singleton table.
_RECONCILE_WATERMARK_KEY = "last_clean_through"
_STATE_STORE_OWNER_KEY = "__ute_state_store_owner_v1__"


def _slug(component: str) -> str:
    """Sanitize one filename component to `[a-z0-9_]` (pass through junk).

    Keeps the resolved path filesystem-safe regardless of how a platform /
    account identifier is spelled.
    """
    cleaned = "".join(c if c.isalnum() or c == "_" else "_" for c in component).lower()
    return cleaned.strip("_") or "unknown"


def default_state_store_path(platform_name: str, account_id: str) -> str:
    """Resolve the default ``StateStore`` location per Section 6.2.

    Returns ``./unified_trading_execution_data/<platform>_<account>.db``
    relative to the process working directory — deterministic regardless of
    the working directory's name (predictable and human-inspectable, never
    hidden or written to a system location).  ``<platform>`` and ``<account>``
    are slugified so the resulting filename is always filesystem-safe.

    Example with ``platform_name="bybit"``, ``account_id="acct123"``:
    ``./unified_trading_execution_data/bybit_acct123.db``.
    """
    filename = f"{_slug(platform_name)}_{_slug(account_id)}.db"
    return os.path.join(".", "unified_trading_execution_data", filename)


# ============================================================
# Instrument serialisation helpers
# ============================================================

# One row of the current-state ``halts`` table: scope + instrument identity +
# reason/detail.  ``scope`` is a closed set, typed literally so callers can
# hand it straight to the halt state machine.
ActiveHaltRow = tuple[Literal["instrument", "account"], Instrument | None, str, str]


def _serialise_instrument(i: Instrument) -> dict[str, Any]:
    return {
        "symbol": i.symbol,
        "quote_currency": i.quote_currency,
        "asset_class": i.asset_class.value,
        "exchange": i.exchange,
        "currency": i.currency,
        "expiry": i.expiry.isoformat() if i.expiry else None,
        "strike": str(i.strike) if i.strike is not None else None,
        "option_right": i.option_right.value if i.option_right else None,
        "multiplier": format(i.multiplier, "f") if i.multiplier is not None else None,
        "platform_symbol": i.platform_symbol,
    }


def _deserialise_instrument(d: dict[str, Any]) -> Instrument:
    return Instrument(
        symbol=d["symbol"],
        quote_currency=d.get("quote_currency"),
        asset_class=AssetClass(d["asset_class"]),
        exchange=d.get("exchange"),
        currency=d.get("currency"),
        expiry=datetime.strptime(d["expiry"], "%Y-%m-%d").date() if d.get("expiry") else None,
        strike=Decimal(d["strike"]) if d.get("strike") else None,
        option_right=OptionRight(d["option_right"]) if d.get("option_right") else None,
        multiplier=Decimal(str(d["multiplier"])) if d.get("multiplier") is not None else None,
        platform_symbol=d.get("platform_symbol"),
    )


def _serialise_decimal_list(items: list[Decimal]) -> str:
    return json.dumps([str(x) for x in items])


def _attachment_from_columns(trigger: str | None, limit: str | None) -> TpSlAttachment | None:
    if not trigger:
        return None
    return TpSlAttachment(
        trigger_price=Decimal(trigger),
        limit_price=Decimal(limit) if limit else None,
    )


def _intent_from_row(row: aiosqlite.Row) -> OrderSubmissionIntent:
    d = dict(row)
    return OrderSubmissionIntent(
        client_order_id=d["client_order_id"],
        correlation_id=d["correlation_id"],
        instrument=_deserialise_instrument(d),
        order_type=OrderType(d["order_type"]),
        side=OrderSide(d["side"]),
        quantity=Decimal(d["quantity"]),
        time_in_force=TimeInForce(d["time_in_force"]),
        price=Decimal(d["price"]) if d["price"] else None,
        stop_price=Decimal(d["stop_price"]) if d["stop_price"] else None,
        reduce_only=bool(d["reduce_only"]),
        client_tag=d["client_tag"],
        take_profit=_attachment_from_columns(d["take_profit_trigger"], d["take_profit_limit"]),
        stop_loss=_attachment_from_columns(d["stop_loss_trigger"], d["stop_loss_limit"]),
        expire_at=datetime.fromisoformat(d["expire_at"]) if d["expire_at"] else None,
        state=OrderSubmissionState(d["state"]),
        submitted_at=datetime.fromisoformat(d["submitted_at"]),
        updated_at=datetime.fromisoformat(d["updated_at"]),
        platform_order_id=d["platform_order_id"],
        venue_namespace=d["venue_namespace"],
        detail=d["detail"],
    )


# ============================================================
# Trailing state serialisation helpers
# ============================================================

# Column order used by every trailing_states insert/select.  ``offset`` is an
# SQL keyword, so the generated column list double-quotes every name.
_TRAILING_COLUMNS: tuple[str, ...] = (
    "trailing_id",
    "symbol",
    "quote_currency",
    "asset_class",
    "exchange",
    "currency",
    "expiry",
    "strike",
    "option_right",
    "multiplier",
    "platform_symbol",
    "position_id",
    "position_opened_at",
    "side",
    "mode",
    "routing_reason",
    "phase",
    "offset_type",
    "offset",
    "basis",
    "resolved_basis",
    "protection_trigger_basis",
    "activation",
    "activation_price",
    "activation_profit_percent",
    "initial_stop_type",
    "initial_stop_value",
    "take_profit_type",
    "take_profit_value",
    "step",
    "atr_period",
    "atr_timeframe",
    "atr_value",
    "atr_as_of",
    "entry_price",
    "quantity",
    "current_stop",
    "current_take_profit",
    "stop_owned",
    "take_profit_owned",
    "previous_stop_loss",
    "previous_take_profit",
    "best_basis",
    "resolved_activation_price",
    "activated",
    "native_id",
    "last_reprice_at",
    "reprice_count",
    "last_error",
    "failure_count",
    "created_at",
    "updated_at",
)


def _decimal_or_none(value: Decimal | None) -> str | None:
    return str(value) if value is not None else None


def _datetime_or_none(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _parse_decimal(value: str | None) -> Decimal | None:
    return Decimal(value) if value is not None else None


def _parse_datetime(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value is not None else None


def _serialise_protection_level(
    level: ProtectionLevel | None,
) -> tuple[str | None, str | None]:
    if level is None:
        return None, None
    return level.type.value, str(level.value)


def _deserialise_protection_level(
    type_value: str | None, value: str | None
) -> ProtectionLevel | None:
    if type_value is None or value is None:
        return None
    return ProtectionLevel(type=ProtectionLevelType(type_value), value=Decimal(value))


def _serialise_trailing_state(state: TrailingState) -> dict[str, Any]:
    i = _serialise_instrument(state.instrument)
    spec = state.spec
    initial_stop_type, initial_stop_value = _serialise_protection_level(spec.initial_stop)
    take_profit_type, take_profit_value = _serialise_protection_level(spec.take_profit)
    return {
        "trailing_id": state.trailing_id,
        **i,
        "position_id": state.position_id,
        "position_opened_at": _datetime_or_none(state.position_opened_at),
        "side": state.side.value,
        "mode": state.mode.value,
        "routing_reason": state.routing_reason,
        "phase": state.phase.value,
        "offset_type": spec.offset_type.value,
        "offset": str(spec.offset),
        "basis": spec.basis.value if spec.basis is not None else None,
        "resolved_basis": (
            state.resolved_basis.value if state.resolved_basis is not None else None
        ),
        "protection_trigger_basis": (
            state.protection_trigger_basis.value
            if state.protection_trigger_basis is not None
            else None
        ),
        "activation": spec.activation.value,
        "activation_price": _decimal_or_none(spec.activation_price),
        "activation_profit_percent": _decimal_or_none(spec.activation_profit_percent),
        "initial_stop_type": initial_stop_type,
        "initial_stop_value": initial_stop_value,
        "take_profit_type": take_profit_type,
        "take_profit_value": take_profit_value,
        "step": _decimal_or_none(spec.step),
        "atr_period": spec.atr_period,
        "atr_timeframe": (spec.atr_timeframe.value if spec.atr_timeframe is not None else None),
        "atr_value": _decimal_or_none(state.atr_value),
        "atr_as_of": _datetime_or_none(state.atr_as_of),
        "entry_price": str(state.entry_price),
        "quantity": str(state.quantity),
        "current_stop": _decimal_or_none(state.current_stop),
        "current_take_profit": _decimal_or_none(state.current_take_profit),
        "stop_owned": int(state.stop_owned),
        "take_profit_owned": int(state.take_profit_owned),
        "previous_stop_loss": _decimal_or_none(state.previous_stop_loss),
        "previous_take_profit": _decimal_or_none(state.previous_take_profit),
        "best_basis": _decimal_or_none(state.best_basis),
        "resolved_activation_price": _decimal_or_none(state.resolved_activation_price),
        "activated": int(state.activated),
        "native_id": state.native_id,
        "last_reprice_at": _datetime_or_none(state.last_reprice_at),
        "reprice_count": state.reprice_count,
        "last_error": state.last_error,
        "failure_count": state.failure_count,
        "created_at": state.created_at.isoformat(),
        "updated_at": state.updated_at.isoformat(),
    }


def _row_to_trailing_state(row: aiosqlite.Row) -> TrailingState:
    atr_timeframe = row["atr_timeframe"]
    spec = TrailingSpec(
        offset_type=TrailingOffsetType(row["offset_type"]),
        offset=Decimal(row["offset"]),
        basis=TrailingBasis(row["basis"]) if row["basis"] is not None else None,
        activation=TrailingActivation(row["activation"]),
        activation_price=_parse_decimal(row["activation_price"]),
        activation_profit_percent=_parse_decimal(row["activation_profit_percent"]),
        initial_stop=_deserialise_protection_level(
            row["initial_stop_type"], row["initial_stop_value"]
        ),
        take_profit=_deserialise_protection_level(
            row["take_profit_type"], row["take_profit_value"]
        ),
        step=_parse_decimal(row["step"]),
        atr_period=row["atr_period"],
        atr_timeframe=CandleTimeframe(atr_timeframe) if atr_timeframe is not None else None,
    )
    return TrailingState(
        trailing_id=row["trailing_id"],
        instrument=_deserialise_instrument(dict(row)),
        position_id=row["position_id"],
        mode=TrailingMode(row["mode"]),
        phase=TrailingPhase(row["phase"]),
        spec=spec,
        side=OrderSide(row["side"]),
        entry_price=Decimal(row["entry_price"]),
        quantity=Decimal(row["quantity"]),
        created_at=datetime.fromisoformat(row["created_at"]),
        updated_at=datetime.fromisoformat(row["updated_at"]),
        position_opened_at=_parse_datetime(row["position_opened_at"]),
        routing_reason=row["routing_reason"],
        resolved_basis=(
            TrailingBasis(row["resolved_basis"]) if row["resolved_basis"] is not None else None
        ),
        protection_trigger_basis=(
            TrailingBasis(row["protection_trigger_basis"])
            if row["protection_trigger_basis"] is not None
            else None
        ),
        current_stop=_parse_decimal(row["current_stop"]),
        current_take_profit=_parse_decimal(row["current_take_profit"]),
        stop_owned=bool(row["stop_owned"]),
        take_profit_owned=bool(row["take_profit_owned"]),
        previous_stop_loss=_parse_decimal(row["previous_stop_loss"]),
        previous_take_profit=_parse_decimal(row["previous_take_profit"]),
        best_basis=_parse_decimal(row["best_basis"]),
        resolved_activation_price=_parse_decimal(row["resolved_activation_price"]),
        activated=bool(row["activated"]),
        atr_value=_parse_decimal(row["atr_value"]),
        atr_as_of=_parse_datetime(row["atr_as_of"]),
        native_id=row["native_id"],
        last_reprice_at=_parse_datetime(row["last_reprice_at"]),
        reprice_count=row["reprice_count"],
        last_error=row["last_error"],
        failure_count=row["failure_count"],
    )


# ============================================================
# StateStore ABC
# ============================================================


class StateStore(ABC):
    """Pluggable storage backend for the state mirror and audit trail."""

    async def bind_owner(self, platform_name: str, account_id: str) -> None:
        """Bind this store to one platform/account pair.

        The default implementation persists the owner through the adapter
        configuration API. Backends that support multiple concurrent
        connections should override this with an atomic compare-and-set.
        """
        expected = json.dumps(
            {"platform_name": platform_name, "account_id": account_id},
            sort_keys=True,
            separators=(",", ":"),
        )
        lock = getattr(self, "_owner_binding_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            self._owner_binding_lock = lock
        async with lock:
            existing = await self.get_adapter_config(_STATE_STORE_OWNER_KEY)
            if existing is None:
                await self.set_adapter_config(_STATE_STORE_OWNER_KEY, expected)
                existing = await self.get_adapter_config(_STATE_STORE_OWNER_KEY)
            if existing != expected:
                raise StateStoreOwnershipError(
                    f"State store {self.path!r} is bound to {existing}; "
                    f"cannot use it for {platform_name!r} account {account_id!r}. "
                    "Use a separate state store for each platform/account."
                )

    @abstractmethod
    async def upsert_position(self, position: Position) -> None: ...
    @abstractmethod
    async def delete_position(self, instrument: Instrument, position_id: str) -> None: ...
    @abstractmethod
    async def upsert_balance(self, balance: Balance) -> None: ...
    @abstractmethod
    async def upsert_order(self, order: OrderRecord) -> None: ...
    @abstractmethod
    async def upsert_fill(self, fill: FillRecord) -> None: ...
    async def upsert_fills_batch(self, fills: list[FillRecord]) -> None:
        """Batched insert — default implementation calls upsert_fill in a loop."""
        for fill in fills:
            await self.upsert_fill(fill)

    @abstractmethod
    async def delete_orders_by_client_ids(self, client_order_ids: list[str]) -> None: ...
    @abstractmethod
    async def delete_fills_by_client_ids(
        self,
        client_order_ids: list[str],
        *,
        since: datetime | None = None,
        end: datetime | None = None,
    ) -> None: ...
    @abstractmethod
    async def delete_fills_by_platform_fill_ids(self, platform_fill_ids: list[str]) -> None: ...

    @abstractmethod
    async def write_audit_event(self, event: AuditEvent) -> None: ...
    @abstractmethod
    async def write_reconciliation_event(self, event: ReconciliationEvent) -> None: ...
    @abstractmethod
    async def write_halt_event(self, event: HaltEvent) -> None: ...

    @abstractmethod
    async def get_positions(self, instrument: Instrument) -> list[Position]: ...
    @abstractmethod
    async def get_net_position(self, instrument: Instrument) -> Position | None: ...
    @abstractmethod
    async def get_balance(self, currency: str) -> Balance | None: ...
    @abstractmethod
    async def get_order(self, client_order_id: str) -> OrderRecord | None: ...

    async def upsert_order_submission_intent(self, intent: OrderSubmissionIntent) -> None:
        """Persist one submission intent (insert or full replace).

        Concrete default is a no-op; SQLite overrides this so intents survive a
        crash and can be resolved after restart.
        """
        return None

    async def get_order_submission_intent(
        self, client_order_id: str
    ) -> OrderSubmissionIntent | None:
        """Read one submission intent by client order ID.

        Concrete default returns None (no intent persistence).
        """
        return None

    async def get_unresolved_order_submission_intents(self) -> list[OrderSubmissionIntent]:
        """Return intents that are not yet resolved or definitively rejected.

        Concrete default returns an empty list (no intent persistence).
        """
        return []

    async def query_open_orders(self, *, limit: int = 1000) -> list[OrderRecord]:
        """Return orders currently live on the platform (PENDING/OPEN/PARTIALLY_FILLED).

        Used by reconciliation to compare open order sets.  The default
        implementation filters ``query_orders`` by live status; SQLite
        overrides this with a status-filtered query.
        """
        orders = await self.query_orders(limit=limit)
        return [o for o in orders if o.status in LIVE_ORDER_STATUSES]

    @abstractmethod
    async def query_orders(
        self,
        *,
        instrument: Instrument | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 1000,
    ) -> list[OrderRecord]: ...
    @abstractmethod
    async def query_fills(
        self,
        *,
        instrument: Instrument | None = None,
        position_id: str | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 1000,
    ) -> list[FillRecord]: ...
    @abstractmethod
    async def query_positions(
        self,
        *,
        instrument: Instrument | None = None,
        limit: int = 1000,
    ) -> list[Position]: ...
    @abstractmethod
    async def query_balances(
        self,
        *,
        currency: str | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 1000,
    ) -> list[Balance]: ...
    @abstractmethod
    async def query_reconciliation_events(
        self, *, start: datetime | None = None, end: datetime | None = None, limit: int = 1000
    ) -> list[ReconciliationEvent]: ...
    @abstractmethod
    async def query_halt_events(
        self, *, start: datetime | None = None, end: datetime | None = None, limit: int = 1000
    ) -> list[HaltEvent]: ...

    @abstractmethod
    async def query_audit_events(
        self, *, start: datetime | None = None, end: datetime | None = None, limit: int = 1000
    ) -> list[AuditEvent]: ...

    @abstractmethod
    async def get_adapter_config(self, key: str) -> str | None: ...
    @abstractmethod
    async def set_adapter_config(self, key: str, value: str) -> None: ...
    @abstractmethod
    async def delete_adapter_config(self, key: str) -> None: ...
    @abstractmethod
    async def list_adapter_config(self, prefix: str) -> dict[str, str]: ...

    async def get_reconcile_watermark(self) -> datetime | None:
        """Return the persisted reconciliation "clean through" watermark, or None.

        Concrete default returns None; SQLite overrides this with the value
        persisted in the ``reconciliation_state`` table.  Backends that do not
        persist a watermark simply reconcile forward-only from first connect.
        """
        return None

    async def set_reconcile_watermark(self, watermark: datetime) -> None:
        """Persist the reconciliation "clean through" watermark.

        Concrete default is a no-op; SQLite overrides this to write the value
        into the ``reconciliation_state`` table.
        """
        return None

    async def get_active_halts(self) -> list[ActiveHaltRow]:
        """Return currently-active halts as ``(scope, instrument, reason, detail)``.

        Concrete default returns an empty list (no halt persistence).  SQLite
        overrides this to read the ``halts`` current-state table so halts
        survive a restart.
        """
        return []

    async def upsert_halt(
        self,
        scope: Literal["instrument", "account"],
        instrument: Instrument | None,
        reason: str,
        detail: str,
    ) -> None:
        """Record an active halt in the current-state ``halts`` table.

        Concrete default is a no-op; SQLite overrides this to persist the halt.
        """
        return None

    async def delete_halt(
        self, scope: Literal["instrument", "account"], instrument: Instrument | None
    ) -> None:
        """Remove an active halt from the current-state ``halts`` table.

        Concrete default is a no-op; SQLite overrides this to persist the clear.
        """
        return None

    async def upsert_trailing_state(self, state: TrailingState) -> None:
        """Write one trailing state row (insert or full replace).

        Concrete default is a no-op; SQLite overrides this to persist the row.
        Callers must hold the state's lock and pass the current full record,
        never a snapshot captured before an await.
        """
        return None

    async def get_trailing_state(self, trailing_id: str) -> TrailingState | None:
        """Load one trailing state, or ``None`` when it does not exist.

        Concrete default returns ``None``; SQLite overrides this.
        """
        return None

    async def list_trailing_states(
        self,
        *,
        instrument: Instrument | None = None,
        phases: tuple[TrailingPhase, ...] | None = None,
    ) -> list[TrailingState]:
        """List trailing states, newest first.

        ``instrument`` filters on the full instrument identity, including
        ``quote_currency``; never on ``symbol`` alone.  ``phases`` restricts
        the result to the given lifecycle phases.  Concrete default returns an
        empty list; SQLite overrides this.
        """
        return []

    @abstractmethod
    async def initialize(self) -> None: ...
    @abstractmethod
    async def close(self) -> None: ...

    @property
    @abstractmethod
    def conn(self) -> Any:
        """Escape hatch: the raw DB connection for ad-hoc queries.

        Used sparingly by engine-level reconciliation logic (e.g., DELETE
        of orphan orders). Backends that don't expose a connection object
        raise NotImplementedError.
        """
        ...

    async def flush(self) -> None:
        """Ensure all pending writes are durable before teardown.

        The default is a no-op. SQLiteStateStore overrides this with a
        WAL checkpoint to force pending WAL frames into the main database
        file before the engine disconnects.
        """
        return

    @property
    @abstractmethod
    def path(self) -> str: ...


# ============================================================
# SQLiteStateStore
# ============================================================


class SQLiteStateStore(StateStore):
    """Default v1 StateStore backed by SQLite via aiosqlite.

    WAL journal mode, synchronous=NORMAL, foreign keys enabled.
    Schema migrations run automatically on initialize().
    """

    def __init__(self, db_path: str = ":memory:") -> None:
        self._path = db_path
        self._conn: aiosqlite.Connection | None = None
        # Single aiosqlite connection ⇒ concurrent writers must not interleave
        # their `BEGIN`/`COMMIT` spans. Held for the whole duration of every
        # mutating operation so a second `BEGIN` can never fire while another
        # transaction is open (the "cannot start a transaction within a
        # transaction" crash).
        self._write_lock = asyncio.Lock()

    @property
    def path(self) -> str:
        return self._path

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("SQLiteStateStore not initialised — call initialize() first")
        return self._conn

    # ---- Lifecycle ----

    async def initialize(self) -> None:
        if self._path != ":memory:":
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self._path, isolation_level=None)
        self._conn.row_factory = aiosqlite.Row
        await self._run_migrations()

    async def bind_owner(self, platform_name: str, account_id: str) -> None:
        """Atomically bind this database to one platform/account pair."""
        expected = json.dumps(
            {"platform_name": platform_name, "account_id": account_id},
            sort_keys=True,
            separators=(",", ":"),
        )
        now = datetime.now(tz=UTC).isoformat()
        async with self._write_lock:
            await self.conn.execute("BEGIN IMMEDIATE")
            try:
                cursor = await self.conn.execute(
                    "SELECT value FROM adapter_config WHERE key=?",
                    (_STATE_STORE_OWNER_KEY,),
                )
                row = await cursor.fetchone()
                if row is None:
                    await self.conn.execute(
                        "INSERT INTO adapter_config (key, value, updated_at) VALUES (?, ?, ?)",
                        (_STATE_STORE_OWNER_KEY, expected, now),
                    )
                elif str(row[0]) != expected:
                    raise StateStoreOwnershipError(
                        f"State store {self.path!r} is bound to {row[0]}; "
                        f"cannot use it for {platform_name!r} account {account_id!r}. "
                        "Use a separate state store for each platform/account."
                    )
            except BaseException:
                await self.conn.rollback()
                raise
            else:
                await self.conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    async def flush(self) -> None:
        """Force WAL checkpoint so pending writes are durable on disk."""
        if self._conn is not None:
            async with self._write_lock:
                # TRUNCATE mode writes the WAL back into the main DB, then
                # resets the WAL to zero bytes — ideal for orderly shutdown.
                await self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    async def _run_migrations(self) -> None:
        await self.conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_version (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)"
        )
        cursor = await self.conn.execute("SELECT COALESCE(MAX(version), 0) FROM schema_version")
        row = await cursor.fetchone()
        assert row is not None, "SELECT with aggregation returned no row"
        current = row[0]

        sql_files = sorted(
            [f for f in os.listdir(MIGRATIONS_DIR) if f.endswith(".sql")],
        )
        for fname in sql_files:
            version = int(fname.split("_")[0])
            if version <= current:
                continue
            sql_path = MIGRATIONS_DIR / fname
            sql = sql_path.read_text()
            await self.conn.executescript(sql)
            now = datetime.now(tz=UTC).isoformat()
            await self.conn.execute(
                "INSERT INTO schema_version (version, applied_at) VALUES (?, ?)",
                (version, now),
            )
            await self.conn.commit()

    # ---- Upserts ----

    async def upsert_position(self, position: Position) -> None:
        if position.position_id is None:
            raise ValueError("position_id is required to persist a position")
        async with self._write_lock:
            i = _serialise_instrument(position.instrument)
            now = position.updated_at.isoformat()
            await self.conn.execute("BEGIN")
            try:
                await self.conn.execute(
                    """DELETE FROM positions WHERE symbol=? AND quote_currency IS ?
                       AND asset_class=? AND position_id=?""",
                    (
                        i["symbol"],
                        i["quote_currency"],
                        i["asset_class"],
                        position.position_id,
                    ),
                )
                await self.conn.execute(
                    """INSERT INTO positions
                       (symbol, quote_currency, asset_class, exchange, currency,
                        expiry, strike, option_right, multiplier, platform_symbol,
                        position_id, quantity, average_entry_price, updated_at,
                        opened_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        i["symbol"],
                        i["quote_currency"],
                        i["asset_class"],
                        i["exchange"],
                        i["currency"],
                        i["expiry"],
                        i["strike"],
                        i["option_right"],
                        i["multiplier"],
                        i["platform_symbol"],
                        position.position_id,
                        str(position.quantity),
                        str(position.average_entry_price),
                        now,
                        position.opened_at.isoformat() if position.opened_at else None,
                    ),
                )
            except BaseException:
                await self.conn.rollback()
                raise
            else:
                await self.conn.commit()

    async def delete_position(self, instrument: Instrument, position_id: str) -> None:
        async with self._write_lock:
            i = _serialise_instrument(instrument)
            await self.conn.execute(
                "DELETE FROM positions WHERE symbol=? AND quote_currency IS ? "
                "AND asset_class=? AND position_id=?",
                (i["symbol"], i["quote_currency"], i["asset_class"], position_id),
            )

    async def upsert_balance(self, balance: Balance) -> None:
        async with self._write_lock:
            now = balance.updated_at.isoformat()
            await self.conn.execute("BEGIN")
            try:
                await self.conn.execute(
                    "INSERT OR REPLACE INTO balances (currency, free, used, total, updated_at) VALUES (?,?,?,?,?)",
                    (
                        balance.currency,
                        str(balance.free),
                        str(balance.used),
                        str(balance.total),
                        now,
                    ),
                )
                await self.conn.execute(
                    "INSERT INTO balance_history (currency, free, used, total, recorded_at) VALUES (?,?,?,?,?)",
                    (
                        balance.currency,
                        str(balance.free),
                        str(balance.used),
                        str(balance.total),
                        now,
                    ),
                )
            except BaseException:
                await self.conn.rollback()
                raise
            else:
                await self.conn.commit()

    async def upsert_order(self, order: OrderRecord) -> None:
        async with self._write_lock:
            i = _serialise_instrument(order.instrument)
            now = datetime.now(tz=UTC).isoformat()
            await self.conn.execute("BEGIN")
            try:
                # Current state: latest snapshot per client_order_id.
                await self.conn.execute(
                    """INSERT OR REPLACE INTO orders
                       (client_order_id, symbol, quote_currency, asset_class, exchange, currency,
                        expiry, strike, option_right, multiplier, platform_symbol,
                        order_type, side, quantity, time_in_force, price, stop_price,
                        reduce_only, client_tag,
                        take_profit_trigger, take_profit_limit,
                        stop_loss_trigger, stop_loss_limit,
                        platform_order_id, status, filled_quantity, average_fill_price,
                        correlation_id, created_at, updated_at, expire_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        order.client_order_id,
                        i["symbol"],
                        i["quote_currency"],
                        i["asset_class"],
                        i["exchange"],
                        i["currency"],
                        i["expiry"],
                        i["strike"],
                        i["option_right"],
                        i["multiplier"],
                        i["platform_symbol"],
                        order.order_type.value,
                        order.side.value,
                        str(order.quantity),
                        order.time_in_force.value,
                        str(order.price) if order.price else None,
                        str(order.stop_price) if order.stop_price else None,
                        1 if order.reduce_only else 0,
                        order.client_tag,
                        str(order.take_profit.trigger_price) if order.take_profit else None,
                        str(order.take_profit.limit_price)
                        if order.take_profit and order.take_profit.limit_price
                        else None,
                        str(order.stop_loss.trigger_price) if order.stop_loss else None,
                        str(order.stop_loss.limit_price)
                        if order.stop_loss and order.stop_loss.limit_price
                        else None,
                        order.platform_order_id,
                        order.status.value,
                        str(order.filled_quantity),
                        str(order.average_fill_price) if order.average_fill_price else None,
                        order.correlation_id,
                        order.created_at.isoformat(),
                        order.updated_at.isoformat(),
                        order.expire_at.isoformat() if order.expire_at else None,
                    ),
                )
                # Append-only lifecycle snapshot: preserves terminal transitions
                # and orders later removed from `orders` by orphan resolution.
                await self.conn.execute(
                    """INSERT INTO order_history
                       (client_order_id, symbol, quote_currency, asset_class, exchange, currency,
                        expiry, strike, option_right, multiplier, platform_symbol,
                        order_type, side, quantity, time_in_force, price, stop_price,
                        reduce_only, client_tag,
                        take_profit_trigger, take_profit_limit,
                        stop_loss_trigger, stop_loss_limit,
                        platform_order_id, status, filled_quantity, average_fill_price,
                        correlation_id, created_at, updated_at, recorded_at, expire_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        order.client_order_id,
                        i["symbol"],
                        i["quote_currency"],
                        i["asset_class"],
                        i["exchange"],
                        i["currency"],
                        i["expiry"],
                        i["strike"],
                        i["option_right"],
                        i["multiplier"],
                        i["platform_symbol"],
                        order.order_type.value,
                        order.side.value,
                        str(order.quantity),
                        order.time_in_force.value,
                        str(order.price) if order.price else None,
                        str(order.stop_price) if order.stop_price else None,
                        1 if order.reduce_only else 0,
                        order.client_tag,
                        str(order.take_profit.trigger_price) if order.take_profit else None,
                        str(order.take_profit.limit_price)
                        if order.take_profit and order.take_profit.limit_price
                        else None,
                        str(order.stop_loss.trigger_price) if order.stop_loss else None,
                        str(order.stop_loss.limit_price)
                        if order.stop_loss and order.stop_loss.limit_price
                        else None,
                        order.platform_order_id,
                        order.status.value,
                        str(order.filled_quantity),
                        str(order.average_fill_price) if order.average_fill_price else None,
                        order.correlation_id,
                        order.created_at.isoformat(),
                        order.updated_at.isoformat(),
                        now,
                        order.expire_at.isoformat() if order.expire_at else None,
                    ),
                )
            except BaseException:
                await self.conn.rollback()
                raise
            else:
                await self.conn.commit()

    async def upsert_fill(self, fill: FillRecord) -> None:
        async with self._write_lock:
            i = _serialise_instrument(fill.instrument)
            await self.conn.execute(
                """INSERT INTO fills
                   (client_order_id, platform_fill_id, symbol, quote_currency, asset_class,
                    exchange, currency, expiry, strike, option_right, multiplier,
                    platform_symbol, fill_quantity, fill_price, fill_timestamp,
                    fee_currency, fee_amount, correlation_id, position_id, reason, entry)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(platform_fill_id) DO UPDATE SET
                           client_order_id = excluded.client_order_id,
                           symbol = excluded.symbol,
                           quote_currency = excluded.quote_currency,
                           asset_class = excluded.asset_class,
                           exchange = excluded.exchange,
                           currency = excluded.currency,
                           expiry = excluded.expiry,
                           strike = excluded.strike,
                           option_right = excluded.option_right,
                           multiplier = excluded.multiplier,
                           platform_symbol = excluded.platform_symbol,
                           fill_quantity = excluded.fill_quantity,
                           fill_price = excluded.fill_price,
                           fill_timestamp = excluded.fill_timestamp,
                           fee_currency = excluded.fee_currency,
                           fee_amount = excluded.fee_amount,
                           correlation_id = excluded.correlation_id,
                           position_id = excluded.position_id,
                           reason = excluded.reason,
                           entry = excluded.entry""",
                (
                    fill.client_order_id,
                    fill.platform_fill_id,
                    i["symbol"],
                    i["quote_currency"],
                    i["asset_class"],
                    i["exchange"],
                    i["currency"],
                    i["expiry"],
                    i["strike"],
                    i["option_right"],
                    i["multiplier"],
                    i["platform_symbol"],
                    str(fill.fill_quantity),
                    str(fill.fill_price),
                    fill.fill_timestamp.isoformat(),
                    fill.fee_currency,
                    str(fill.fee_amount) if fill.fee_amount else None,
                    fill.correlation_id,
                    fill.position_id,
                    fill.reason.value if fill.reason else None,
                    fill.entry.value if fill.entry else None,
                ),
            )

    async def upsert_fills_batch(self, fills: list[FillRecord]) -> None:
        """Batched insert for reconciliation writes — single transaction."""
        async with self._write_lock:
            await self.conn.execute("BEGIN")
            try:
                for fill in fills:
                    await self.upsert_fill_unlocked(fill)
            except BaseException:
                await self.conn.rollback()
                raise
            else:
                await self.conn.commit()

    async def upsert_fill_unlocked(self, fill: FillRecord) -> None:
        """Non-locking insert of a single fill — callers must hold the write lock.

        Used by ``upsert_fills_batch`` so each row does not re-acquire the lock
        (the batch already holds it).  Not part of the public ``StateStore`` API.
        """
        i = _serialise_instrument(fill.instrument)
        await self.conn.execute(
            """INSERT INTO fills
               (client_order_id, platform_fill_id, symbol, quote_currency, asset_class,
                exchange, currency, expiry, strike, option_right, multiplier,
                platform_symbol, fill_quantity, fill_price, fill_timestamp,
                fee_currency, fee_amount, correlation_id, position_id, reason, entry)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(platform_fill_id) DO UPDATE SET
                       client_order_id = excluded.client_order_id,
                       symbol = excluded.symbol,
                       quote_currency = excluded.quote_currency,
                       asset_class = excluded.asset_class,
                       exchange = excluded.exchange,
                       currency = excluded.currency,
                       expiry = excluded.expiry,
                       strike = excluded.strike,
                       option_right = excluded.option_right,
                       multiplier = excluded.multiplier,
                       platform_symbol = excluded.platform_symbol,
                       fill_quantity = excluded.fill_quantity,
                       fill_price = excluded.fill_price,
                       fill_timestamp = excluded.fill_timestamp,
                       fee_currency = excluded.fee_currency,
                       fee_amount = excluded.fee_amount,
                       correlation_id = excluded.correlation_id,
                       position_id = excluded.position_id,
                       reason = excluded.reason,
                       entry = excluded.entry""",
            (
                fill.client_order_id,
                fill.platform_fill_id,
                i["symbol"],
                i["quote_currency"],
                i["asset_class"],
                i["exchange"],
                i["currency"],
                i["expiry"],
                i["strike"],
                i["option_right"],
                i["multiplier"],
                i["platform_symbol"],
                str(fill.fill_quantity),
                str(fill.fill_price),
                fill.fill_timestamp.isoformat(),
                fill.fee_currency,
                str(fill.fee_amount) if fill.fee_amount else None,
                fill.correlation_id,
                fill.position_id,
                fill.reason.value if fill.reason else None,
                fill.entry.value if fill.entry else None,
            ),
        )

    # ---- Locked deletes (reconciliation) ----

    async def delete_orders_by_client_ids(self, client_order_ids: list[str]) -> None:
        """Delete current-state order rows by client id, holding the write lock.

        Used by reconciliation's orphan-in-local resolution.  Bypassing the
        lock (as raw ``conn`` access did) let these interleave with an open
        ``BEGIN`` from a concurrent upsert.
        """
        async with self._write_lock:
            for client_order_id in client_order_ids:
                await self.conn.execute(
                    "DELETE FROM orders WHERE client_order_id = ?",
                    (client_order_id,),
                )

    async def delete_fills_by_client_ids(
        self,
        client_order_ids: list[str],
        *,
        since: datetime | None = None,
        end: datetime | None = None,
    ) -> None:
        """Delete fill rows by client id, holding the write lock.

        ``since`` and ``end`` bound the ``fill_timestamp`` window removed, so
        reconciliation can correct a slice of fills without disturbing
        pre-watermark history (``since``) or a still-in-flight tail (``end``).
        """
        async with self._write_lock:
            for client_order_id in client_order_ids:
                conditions = ["client_order_id = ?"]
                params: list[Any] = [client_order_id]
                if since is not None:
                    conditions.append("fill_timestamp >= ?")
                    params.append(since.isoformat())
                if end is not None:
                    conditions.append("fill_timestamp <= ?")
                    params.append(end.isoformat())
                await self.conn.execute(
                    f"DELETE FROM fills WHERE {' AND '.join(conditions)}",
                    params,
                )

    async def delete_fills_by_platform_fill_ids(self, platform_fill_ids: list[str]) -> None:
        """Delete fill rows by venue execution id, holding the write lock.

        Fill identity is ``platform_fill_id``, not ``client_order_id`` — the
        same trade can be filed under different client ids on the WS and REST
        paths, so deleting by client id would remove unrelated fills.
        """
        async with self._write_lock:
            for platform_fill_id in platform_fill_ids:
                await self.conn.execute(
                    "DELETE FROM fills WHERE platform_fill_id = ?",
                    (platform_fill_id,),
                )

    # ---- Audit trail (append-only) ----

    async def write_audit_event(self, event: AuditEvent) -> None:
        """Append a single audit event. Rejects event_id collisions."""
        async with self._write_lock:
            await self.conn.execute(
                "INSERT INTO audit_events (event_id, timestamp, adapter_name, account_id, correlation_id, event_type, payload_json) VALUES (?,?,?,?,?,?,?)",
                (
                    event.event_id,
                    event.timestamp.isoformat(),
                    event.adapter_name,
                    event.account_id,
                    event.correlation_id,
                    event.event_type,
                    json.dumps(event.payload),
                ),
            )

    async def write_reconciliation_event(self, event: ReconciliationEvent) -> None:
        mismatches_json = json.dumps(
            [
                {
                    "mismatch_type": m.mismatch_type,
                    "instrument": _serialise_instrument(m.instrument) if m.instrument else None,
                    "local_value": m.local_value,
                    "platform_value": m.platform_value,
                }
                for m in event.mismatches
            ]
        )
        async with self._write_lock:
            await self.conn.execute(
                "INSERT INTO reconciliation_events (event_id, timestamp, adapter_name, account_id, correlation_id, mismatches_json, duration_ms) VALUES (?,?,?,?,?,?,?)",
                (
                    event.event_id,
                    event.timestamp.isoformat(),
                    event.adapter_name,
                    event.account_id,
                    event.correlation_id,
                    mismatches_json,
                    event.duration_ms,
                ),
            )

    async def write_halt_event(self, event: HaltEvent) -> None:
        inst = event.instrument
        async with self._write_lock:
            i = _serialise_instrument(inst) if inst else None
            await self.conn.execute(
                """INSERT INTO halt_events
                   (event_id, timestamp, adapter_name, account_id, correlation_id,
                    action, scope, symbol, quote_currency, asset_class, exchange,
                    currency, expiry, strike, option_right, multiplier, platform_symbol,
                    reason, detail, cleared_by)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    event.event_id,
                    event.timestamp.isoformat(),
                    event.adapter_name,
                    event.account_id,
                    event.correlation_id,
                    event.action,
                    event.scope,
                    i["symbol"] if i else None,
                    i["quote_currency"] if i else None,
                    i["asset_class"] if i else None,
                    i["exchange"] if i else None,
                    i["currency"] if i else None,
                    i["expiry"] if i else None,
                    i["strike"] if i else None,
                    i["option_right"] if i else None,
                    i["multiplier"] if i else None,
                    i["platform_symbol"] if i else None,
                    event.reason,
                    event.detail,
                    event.cleared_by,
                ),
            )

    # ---- Single-record reads ----

    async def get_positions(self, instrument: Instrument) -> list[Position]:
        async with self._write_lock:
            i = _serialise_instrument(instrument)
            cursor = await self.conn.execute(
                "SELECT quantity, average_entry_price, updated_at, position_id, opened_at "
                "FROM positions WHERE symbol=? AND quote_currency IS ? AND asset_class=?",
                (i["symbol"], i["quote_currency"], i["asset_class"]),
            )
            return [
                Position(
                    instrument=instrument,
                    quantity=Decimal(row["quantity"]),
                    average_entry_price=Decimal(row["average_entry_price"]),
                    updated_at=datetime.fromisoformat(row["updated_at"]),
                    position_id=row["position_id"],
                    opened_at=_parse_datetime(row["opened_at"]),
                )
                for row in await cursor.fetchall()
            ]

    async def get_net_position(self, instrument: Instrument) -> Position | None:
        legs = await self.get_positions(instrument)
        net_quantity = sum((leg.quantity for leg in legs), start=Decimal("0"))
        if net_quantity == 0:
            return None
        weighted = sum(
            (leg.quantity * leg.average_entry_price for leg in legs),
            start=Decimal("0"),
        )
        return Position(
            instrument=instrument,
            quantity=net_quantity,
            average_entry_price=weighted / net_quantity,
            updated_at=max(leg.updated_at for leg in legs),
        )

    async def get_balance(self, currency: str) -> Balance | None:
        async with self._write_lock:
            cursor = await self.conn.execute(
                "SELECT free, used, total, updated_at FROM balances WHERE currency=?",
                (currency,),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            return Balance(
                currency=currency,
                free=Decimal(row["free"]),
                used=Decimal(row["used"]),
                total=Decimal(row["total"]),
                updated_at=datetime.fromisoformat(row["updated_at"]),
            )

    async def get_order(self, client_order_id: str) -> OrderRecord | None:
        async with self._write_lock:
            cursor = await self.conn.execute(
                "SELECT * FROM orders WHERE client_order_id=?",
                (client_order_id,),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            return self._row_to_order_record(row)

    # ---- Order submission intents ----

    async def upsert_order_submission_intent(self, intent: OrderSubmissionIntent) -> None:
        i = _serialise_instrument(intent.instrument)
        async with self._write_lock:
            await self.conn.execute(
                """INSERT OR REPLACE INTO order_submission_intents
                   (client_order_id, correlation_id,
                    symbol, quote_currency, asset_class, exchange, currency, expiry,
                    strike, option_right, multiplier, platform_symbol,
                    order_type, side, quantity, time_in_force, price, stop_price,
                    reduce_only, client_tag,
                    take_profit_trigger, take_profit_limit,
                    stop_loss_trigger, stop_loss_limit,
                    expire_at, platform_order_id, venue_namespace,
                    state, detail, submitted_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    intent.client_order_id,
                    intent.correlation_id,
                    i["symbol"],
                    i["quote_currency"],
                    i["asset_class"],
                    i["exchange"],
                    i["currency"],
                    i["expiry"],
                    i["strike"],
                    i["option_right"],
                    i["multiplier"],
                    i["platform_symbol"],
                    intent.order_type.value,
                    intent.side.value,
                    str(intent.quantity),
                    intent.time_in_force.value,
                    str(intent.price) if intent.price else None,
                    str(intent.stop_price) if intent.stop_price else None,
                    1 if intent.reduce_only else 0,
                    intent.client_tag,
                    str(intent.take_profit.trigger_price) if intent.take_profit else None,
                    str(intent.take_profit.limit_price)
                    if intent.take_profit and intent.take_profit.limit_price
                    else None,
                    str(intent.stop_loss.trigger_price) if intent.stop_loss else None,
                    str(intent.stop_loss.limit_price)
                    if intent.stop_loss and intent.stop_loss.limit_price
                    else None,
                    intent.expire_at.isoformat() if intent.expire_at else None,
                    intent.platform_order_id,
                    intent.venue_namespace,
                    intent.state.value,
                    intent.detail,
                    intent.submitted_at.isoformat(),
                    intent.updated_at.isoformat(),
                ),
            )

    async def get_order_submission_intent(
        self, client_order_id: str
    ) -> OrderSubmissionIntent | None:
        async with self._write_lock:
            cursor = await self.conn.execute(
                "SELECT * FROM order_submission_intents WHERE client_order_id=?",
                (client_order_id,),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            return _intent_from_row(row)

    async def get_unresolved_order_submission_intents(self) -> list[OrderSubmissionIntent]:
        unresolved = (
            OrderSubmissionState.PREPARED.value,
            OrderSubmissionState.DISPATCHED.value,
            OrderSubmissionState.UNKNOWN.value,
        )
        async with self._write_lock:
            cursor = await self.conn.execute(
                """SELECT * FROM order_submission_intents
                   WHERE state IN (?,?,?) ORDER BY submitted_at""",
                unresolved,
            )
            return [_intent_from_row(row) for row in await cursor.fetchall()]

    # ---- Adapter config (key/value, Section 2.1) ----

    async def get_adapter_config(self, key: str) -> str | None:
        async with self._write_lock:
            cursor = await self.conn.execute(
                "SELECT value FROM adapter_config WHERE key=?",
                (key,),
            )
            row = await cursor.fetchone()
            if row is None:
                return None
            return str(row[0])

    async def set_adapter_config(self, key: str, value: str) -> None:
        now = datetime.now(tz=UTC).isoformat()
        async with self._write_lock:
            await self.conn.execute(
                "INSERT OR REPLACE INTO adapter_config (key, value, updated_at) VALUES (?, ?, ?)",
                (key, value, now),
            )

    async def delete_adapter_config(self, key: str) -> None:
        async with self._write_lock:
            await self.conn.execute("DELETE FROM adapter_config WHERE key=?", (key,))

    async def list_adapter_config(self, prefix: str) -> dict[str, str]:
        # The prefix is caller data, not a pattern: escape LIKE wildcards so
        # only literal-prefix rows match (e.g. "margin_mode:" must not match
        # "marginXmode:").  Stored keys are untouched — only the filter narrows.
        escaped = "".join(f"\\{char}" if char in ("\\", "%", "_") else char for char in prefix)
        async with self._write_lock:
            cursor = await self.conn.execute(
                "SELECT key, value FROM adapter_config WHERE key LIKE ? ESCAPE '\\'",
                (escaped + "%",),
            )
            rows = await cursor.fetchall()
            return {str(row["key"]): str(row["value"]) for row in rows}

    async def get_reconcile_watermark(self) -> datetime | None:
        async with self._write_lock:
            cursor = await self.conn.execute(
                "SELECT value FROM reconciliation_state WHERE key=?",
                (_RECONCILE_WATERMARK_KEY,),
            )
            row = await cursor.fetchone()
        if row is None:
            return None
        return datetime.fromisoformat(str(row["value"]))

    async def set_reconcile_watermark(self, watermark: datetime) -> None:
        now = datetime.now(tz=UTC).isoformat()
        async with self._write_lock:
            await self.conn.execute(
                "INSERT OR REPLACE INTO reconciliation_state (key, value, updated_at) VALUES (?,?,?)",
                (_RECONCILE_WATERMARK_KEY, watermark.isoformat(), now),
            )

    # ---- Active-halt persistence (Section 6.4) ----

    async def get_active_halts(self) -> list[ActiveHaltRow]:
        """Read the current-state ``halts`` table for active halts."""
        async with self._write_lock:
            cursor = await self.conn.execute("SELECT * FROM halts")
            results: list[ActiveHaltRow] = []
            for row in await cursor.fetchall():
                instrument = None
                if row["symbol"]:
                    instrument = _deserialise_instrument(dict(row))
                results.append((row["scope"], instrument, row["reason"], row["detail"]))
            return results

    async def upsert_halt(
        self,
        scope: Literal["instrument", "account"],
        instrument: Instrument | None,
        reason: str,
        detail: str,
    ) -> None:
        """Persist an active halt; idempotent via the (scope, symbol, asset_class) key."""
        i = _serialise_instrument(instrument) if instrument is not None else None
        now = datetime.now(tz=UTC).isoformat()
        async with self._write_lock:
            await self.conn.execute("BEGIN")
            try:
                # DELETE + INSERT instead of INSERT OR REPLACE — same NULL-key
                # reason as upsert_position: instrument halts on instruments
                # without a quote currency would otherwise accumulate rows.
                await self.conn.execute(
                    """DELETE FROM halts WHERE scope = ? AND symbol = ?
                       AND quote_currency IS ? AND asset_class = ?""",
                    (
                        scope,
                        i["symbol"] if i else "",
                        i["quote_currency"] if i else "",
                        i["asset_class"] if i else "",
                    ),
                )
                await self.conn.execute(
                    """INSERT INTO halts
                       (scope, symbol, quote_currency, asset_class, exchange, currency,
                        expiry, strike, option_right, multiplier, platform_symbol,
                        reason, detail, entered_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        scope,
                        i["symbol"] if i else "",
                        i["quote_currency"] if i else "",
                        i["asset_class"] if i else "",
                        i["exchange"] if i else None,
                        i["currency"] if i else None,
                        i["expiry"] if i else None,
                        i["strike"] if i else None,
                        i["option_right"] if i else None,
                        i["multiplier"] if i else None,
                        i["platform_symbol"] if i else None,
                        reason,
                        detail,
                        now,
                    ),
                )
            except BaseException:
                await self.conn.rollback()
                raise
            else:
                await self.conn.commit()

    async def delete_halt(
        self, scope: Literal["instrument", "account"], instrument: Instrument | None
    ) -> None:
        """Remove an active halt from the ``halts`` table."""
        async with self._write_lock:
            if instrument is None:
                await self.conn.execute("DELETE FROM halts WHERE scope = ?", (scope,))
            else:
                i = _serialise_instrument(instrument)
                await self.conn.execute(
                    "DELETE FROM halts WHERE scope = ? AND symbol = ? AND quote_currency IS ? "
                    "AND asset_class = ?",
                    (scope, i["symbol"], i["quote_currency"], i["asset_class"]),
                )

    # ---- Trailing states ----

    async def upsert_trailing_state(self, state: TrailingState) -> None:
        """Insert or fully replace one trailing state row."""
        values = _serialise_trailing_state(state)
        columns = ", ".join(f'"{name}"' for name in _TRAILING_COLUMNS)
        placeholders = ", ".join("?" for _ in _TRAILING_COLUMNS)
        params = tuple(values[name] for name in _TRAILING_COLUMNS)
        async with self._write_lock:
            await self.conn.execute("BEGIN")
            try:
                await self.conn.execute(
                    "DELETE FROM trailing_states WHERE trailing_id=?",
                    (state.trailing_id,),
                )
                await self.conn.execute(
                    f"INSERT INTO trailing_states ({columns}) VALUES ({placeholders})",
                    params,
                )
            except BaseException:
                await self.conn.rollback()
                raise
            else:
                await self.conn.commit()

    async def get_trailing_state(self, trailing_id: str) -> TrailingState | None:
        """Load one trailing state by id; terminal rows remain queryable."""
        async with self._write_lock:
            cursor = await self.conn.execute(
                "SELECT * FROM trailing_states WHERE trailing_id=?",
                (trailing_id,),
            )
            row = await cursor.fetchone()
            return _row_to_trailing_state(row) if row is not None else None

    async def list_trailing_states(
        self,
        *,
        instrument: Instrument | None = None,
        phases: tuple[TrailingPhase, ...] | None = None,
    ) -> list[TrailingState]:
        """List trailing states, newest first, optionally filtered."""
        query = "SELECT * FROM trailing_states WHERE 1=1"
        params: list[Any] = []
        if instrument is not None:
            i = _serialise_instrument(instrument)
            query += " AND symbol=? AND quote_currency IS ? AND asset_class=?"
            params.extend([i["symbol"], i["quote_currency"], i["asset_class"]])
        if phases is not None:
            if not phases:
                return []
            query += f" AND phase IN ({', '.join('?' for _ in phases)})"
            params.extend(phase.value for phase in phases)
        query += " ORDER BY updated_at DESC"
        async with self._write_lock:
            cursor = await self.conn.execute(query, params)
            return [_row_to_trailing_state(row) for row in await cursor.fetchall()]

    # ---- Filtered queries ----

    async def query_orders(
        self,
        *,
        instrument: Instrument | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 1000,
    ) -> list[OrderRecord]:
        query = "SELECT * FROM orders WHERE 1=1"
        params: list[Any] = []
        if instrument is not None:
            query += " AND symbol=? AND asset_class=?"
            params.extend([instrument.symbol, instrument.asset_class.value])
        if start is not None:
            query += " AND created_at >= ?"
            params.append(start.isoformat())
        if end is not None:
            query += " AND created_at <= ?"
            params.append(end.isoformat())
        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)
        async with self._write_lock:
            cursor = await self.conn.execute(query, params)
            return [self._row_to_order_record(r) for r in await cursor.fetchall()]

    async def query_open_orders(self, *, limit: int = 1000) -> list[OrderRecord]:
        """Return orders currently live (PENDING/OPEN/PARTIALLY_FILLED)."""
        query = "SELECT * FROM orders WHERE status IN (?,?,?) ORDER BY created_at DESC LIMIT ?"
        params: list[Any] = [
            OrderStatus.PENDING.value,
            OrderStatus.OPEN.value,
            OrderStatus.PARTIALLY_FILLED.value,
            limit,
        ]
        async with self._write_lock:
            cursor = await self.conn.execute(query, params)
            return [self._row_to_order_record(r) for r in await cursor.fetchall()]

    async def query_fills(
        self,
        *,
        instrument: Instrument | None = None,
        position_id: str | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 1000,
    ) -> list[FillRecord]:
        query = "SELECT * FROM fills WHERE 1=1"
        params: list[Any] = []
        if instrument is not None:
            query += " AND symbol=? AND asset_class=?"
            params.extend([instrument.symbol, instrument.asset_class.value])
        if position_id is not None:
            query += " AND position_id=?"
            params.append(position_id)
        if start is not None:
            query += " AND fill_timestamp >= ?"
            params.append(start.isoformat())
        if end is not None:
            query += " AND fill_timestamp <= ?"
            params.append(end.isoformat())
        query += " ORDER BY fill_timestamp DESC LIMIT ?"
        params.append(limit)
        async with self._write_lock:
            cursor = await self.conn.execute(query, params)
            return [self._row_to_fill_record(r) for r in await cursor.fetchall()]

    async def query_positions(
        self,
        *,
        instrument: Instrument | None = None,
        limit: int = 1000,
    ) -> list[Position]:
        query = "SELECT * FROM positions WHERE 1=1"
        params: list[Any] = []
        if instrument is not None:
            query += " AND symbol=? AND quote_currency IS ? AND asset_class=?"
            params.extend(
                [instrument.symbol, instrument.quote_currency, instrument.asset_class.value]
            )
        query += " ORDER BY updated_at DESC LIMIT ?"
        params.append(limit)
        async with self._write_lock:
            cursor = await self.conn.execute(query, params)
            results: list[Position] = []
            for row in await cursor.fetchall():
                inst = _deserialise_instrument(dict(row))
                results.append(
                    Position(
                        instrument=inst,
                        quantity=Decimal(row["quantity"]),
                        average_entry_price=Decimal(row["average_entry_price"]),
                        updated_at=datetime.fromisoformat(row["updated_at"]),
                        position_id=row["position_id"],
                        opened_at=_parse_datetime(row["opened_at"]),
                    )
                )
            return results

    async def query_balances(
        self,
        *,
        currency: str | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 1000,
    ) -> list[Balance]:
        query = "SELECT * FROM balance_history WHERE 1=1"
        params: list[Any] = []
        if currency is not None:
            query += " AND currency=?"
            params.append(currency)
        if start is not None:
            query += " AND recorded_at >= ?"
            params.append(start.isoformat())
        if end is not None:
            query += " AND recorded_at <= ?"
            params.append(end.isoformat())
        query += " ORDER BY recorded_at DESC, id DESC LIMIT ?"
        params.append(limit)
        async with self._write_lock:
            cursor = await self.conn.execute(query, params)
            return [
                Balance(
                    currency=row["currency"],
                    free=Decimal(row["free"]),
                    used=Decimal(row["used"]),
                    total=Decimal(row["total"]),
                    updated_at=datetime.fromisoformat(row["recorded_at"]),
                )
                for row in await cursor.fetchall()
            ]

    async def query_reconciliation_events(
        self, *, start: datetime | None = None, end: datetime | None = None, limit: int = 1000
    ) -> list[ReconciliationEvent]:
        query = "SELECT * FROM reconciliation_events WHERE 1=1"
        params: list[Any] = []
        if start is not None:
            query += " AND timestamp >= ?"
            params.append(start.isoformat())
        if end is not None:
            query += " AND timestamp <= ?"
            params.append(end.isoformat())
        query += " ORDER BY timestamp DESC LIMIT ?"
        params.append(limit)
        async with self._write_lock:
            cursor = await self.conn.execute(query, params)
            results: list[ReconciliationEvent] = []
            for row in await cursor.fetchall():
                mm_data = json.loads(row["mismatches_json"])
                mismatches = tuple(
                    ReconciliationMismatch(
                        mismatch_type=m["mismatch_type"],
                        instrument=_deserialise_instrument(m["instrument"])
                        if m["instrument"]
                        else None,
                        local_value=m["local_value"],
                        platform_value=m["platform_value"],
                    )
                    for m in mm_data
                )
                results.append(
                    ReconciliationEvent(
                        event_id=row["event_id"],
                        timestamp=datetime.fromisoformat(row["timestamp"]),
                        adapter_name=row["adapter_name"],
                        account_id=row["account_id"],
                        correlation_id=row["correlation_id"],
                        mismatches=mismatches,
                        duration_ms=row["duration_ms"],
                    )
                )
            return results

    async def query_halt_events(
        self, *, start: datetime | None = None, end: datetime | None = None, limit: int = 1000
    ) -> list[HaltEvent]:
        query = "SELECT * FROM halt_events WHERE 1=1"
        params: list[Any] = []
        if start is not None:
            query += " AND timestamp >= ?"
            params.append(start.isoformat())
        if end is not None:
            query += " AND timestamp <= ?"
            params.append(end.isoformat())
        query += " ORDER BY timestamp DESC LIMIT ?"
        params.append(limit)
        async with self._write_lock:
            cursor = await self.conn.execute(query, params)
            results: list[HaltEvent] = []
            for row in await cursor.fetchall():
                inst = None
                if row["symbol"] is not None and row["asset_class"] is not None:
                    inst = _deserialise_instrument(dict(row))
                results.append(
                    HaltEvent(
                        event_id=row["event_id"],
                        timestamp=datetime.fromisoformat(row["timestamp"]),
                        adapter_name=row["adapter_name"],
                        account_id=row["account_id"],
                        correlation_id=row["correlation_id"],
                        action=row["action"],
                        scope=row["scope"],
                        instrument=inst,
                        reason=row["reason"],
                        detail=row["detail"],
                        cleared_by=row["cleared_by"],
                    )
                )
            return results

    async def query_audit_events(
        self, *, start: datetime | None = None, end: datetime | None = None, limit: int = 1000
    ) -> list[AuditEvent]:
        """Return filtered audit-trail records, newest first.

        Filters are conjunctive — all supplied criteria must match. When no
        filters are given, returns the most recent audit events up to *limit*.
        """
        query = "SELECT * FROM audit_events WHERE 1=1"
        params: list[Any] = []
        if start is not None:
            query += " AND timestamp >= ?"
            params.append(start.isoformat())
        if end is not None:
            query += " AND timestamp <= ?"
            params.append(end.isoformat())
        query += " ORDER BY timestamp DESC LIMIT ?"
        params.append(limit)
        async with self._write_lock:
            cursor = await self.conn.execute(query, params)
            results: list[AuditEvent] = []
            for row in await cursor.fetchall():
                results.append(
                    AuditEvent(
                        event_id=row["event_id"],
                        timestamp=datetime.fromisoformat(row["timestamp"]),
                        adapter_name=row["adapter_name"],
                        account_id=row["account_id"],
                        correlation_id=row["correlation_id"],
                        event_type=row["event_type"],
                        payload=json.loads(row["payload_json"]),
                    )
                )
            return results

    # ---- Row deserialisation ----

    def _row_to_order_record(self, row: aiosqlite.Row) -> OrderRecord:
        inst = _deserialise_instrument(dict(row))
        tp = None
        if row["take_profit_trigger"] is not None:
            tp = TpSlAttachment(
                trigger_price=Decimal(row["take_profit_trigger"]),
                limit_price=Decimal(row["take_profit_limit"]) if row["take_profit_limit"] else None,
            )
        sl = None
        if row["stop_loss_trigger"] is not None:
            sl = TpSlAttachment(
                trigger_price=Decimal(row["stop_loss_trigger"]),
                limit_price=Decimal(row["stop_loss_limit"]) if row["stop_loss_limit"] else None,
            )
        return OrderRecord(
            instrument=inst,
            order_type=OrderType(row["order_type"]),
            side=OrderSide(row["side"]),
            quantity=Decimal(row["quantity"]),
            time_in_force=TimeInForce(row["time_in_force"]),
            client_order_id=row["client_order_id"],
            price=Decimal(row["price"]) if row["price"] else None,
            stop_price=Decimal(row["stop_price"]) if row["stop_price"] else None,
            reduce_only=bool(row["reduce_only"]),
            client_tag=row["client_tag"],
            take_profit=tp,
            stop_loss=sl,
            platform_order_id=row["platform_order_id"],
            status=OrderStatus(row["status"]),
            filled_quantity=Decimal(row["filled_quantity"]),
            average_fill_price=Decimal(row["average_fill_price"])
            if row["average_fill_price"]
            else None,
            correlation_id=row["correlation_id"],
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
            expire_at=datetime.fromisoformat(row["expire_at"]) if row["expire_at"] else None,
        )

    def _row_to_fill_record(self, row: aiosqlite.Row) -> FillRecord:
        inst = _deserialise_instrument(dict(row))
        return FillRecord(
            client_order_id=row["client_order_id"],
            platform_fill_id=row["platform_fill_id"],
            instrument=inst,
            fill_quantity=Decimal(row["fill_quantity"]),
            fill_price=Decimal(row["fill_price"]),
            fill_timestamp=datetime.fromisoformat(row["fill_timestamp"]),
            fee_currency=row["fee_currency"],
            fee_amount=Decimal(row["fee_amount"]) if row["fee_amount"] else None,
            correlation_id=row["correlation_id"],
            position_id=row["position_id"],
            reason=FillReason(row["reason"]) if row["reason"] else None,
            entry=FillEntry(row["entry"]) if row["entry"] else None,
        )
