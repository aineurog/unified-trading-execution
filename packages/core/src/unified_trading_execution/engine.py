"""Async Engine — the central orchestrator users interact with.

The Engine owns the lifecycle: it wires together the adapter, risk-check
chain, state mirror, event bus, halt state machine, and audit trail. Users
call methods on the Engine, not directly on the adapter — the Engine runs
risk checks, generates IDs, enforces halt rules, tracks rate limits, and
delegates translation-only work to the adapter.

Architecture:
    Engine (lifecycle + public API)
      └─ dispatch/ (pure async orchestration functions)
           ├─ dispatch_place_order
           ├─ dispatch_modify_order
           └─ dispatch_cancel_order
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal

from uuid_extensions import uuid7

from unified_trading_execution.adapter import Adapter
from unified_trading_execution.dispatch import (
    dispatch_cancel_order,
    dispatch_modify_order,
    dispatch_place_order,
)
from unified_trading_execution.errors import (
    EngineShutdownError,
    OrderSubmissionUnresolvedError,
    PlatformConnectionError,
    RateLimitError,
    ReconciliationError,
)
from unified_trading_execution.events import (
    AccountChangedEvent,
    AuditEvent,
    BalanceUpdateEvent,
    ConnectionStateEvent,
    EventBus,
    FillEvent,
    HaltClearedEvent,
    HaltEnteredEvent,
    HaltEvent,
    OrderPlacedEvent,
    OrderStatusEvent,
    PositionUpdateEvent,
    ReconciliationCompleteEvent,
    ReconciliationEvent,
    TrailingStateEvent,
)
from unified_trading_execution.risk import RiskConfig
from unified_trading_execution.state import (
    UNRESOLVED_ORDER_SUBMISSION_REASON,
    HaltConfig,
    HaltStateMachine,
    ReconciliationResult,
    StateStore,
    reconcile,
)
from unified_trading_execution.state.store import SQLiteStateStore, default_state_store_path
from unified_trading_execution.trailing import (
    TrailingConfig,
    TrailingMode,
)
from unified_trading_execution.trailing.manager import TrailingManager
from unified_trading_execution.trailing.worker import TrailingWorker
from unified_trading_execution.types.enums import OrderStatus, TimeInForce
from unified_trading_execution.types.instrument import Instrument, InstrumentSpec
from unified_trading_execution.types.order import (
    FillRecord,
    OrderModification,
    OrderRecord,
    OrderRecoveryContext,
    OrderResolution,
    OrderResolutionKind,
    OrderResult,
    OrderSubmissionIntent,
    OrderSubmissionState,
    UnifiedOrder,
)
from unified_trading_execution.types.position import Balance, Position

logger = logging.getLogger(__name__)

# Default cadence for the automatic reconciliation loop.  Reconciliation runs
# by default so drift is caught without a manual step; pass
# ``reconcile_interval_seconds=None`` to disable it entirely.
DEFAULT_RECONCILE_INTERVAL_SECONDS: float = 30.0

# Independent cadence for the trailing integrity pass.  Reconcile also runs a
# pass, but this timer keeps protection checked when the reconcile loop is
# disabled, and bounds how long a drifted stop can go unnoticed.
DEFAULT_TRAILING_INTEGRITY_INTERVAL_SECONDS: float = 60.0

# Default fill settle lag: the leading edge of the reconciliation fill window
# (in seconds) that is left un-compared, because an execution-stream event can
# land a beat after the REST snapshot already sees the fill.  Comparing that
# still-in-flight tail would flag a phantom ``partial_fill`` for an
# immediately-filled order or its native TP/SL child.  Pass
# ``fill_settle_lag_seconds=0`` to compare fills up to "now" (no settle window).
DEFAULT_FILL_SETTLE_LAG_SECONDS: float = 5.0


def _new_id() -> str:
    return str(uuid7())


def _utcnow() -> datetime:
    return datetime.now(tz=UTC)


def _fill_id_drift(
    local_fills: dict[str, list[FillRecord]],
    platform_fills: dict[str, list[FillRecord]],
) -> tuple[list[FillRecord], list[str], list[FillRecord]]:
    """Diff the fill snapshots by ``platform_fill_id``.

    Returns ``(missing_locally, extra_locally_ids, drifted)``:

    - ``missing_locally``: platform fills whose venue execution id has no
      local row — the WS event never landed or was never persisted.
    - ``extra_locally_ids``: local ``platform_fill_id``s the platform does
      not report inside the window — stale or fabricated rows to remove.
    - ``drifted``: fills present on both sides whose quantity or price
      disagree; the platform record is returned with the *local*
      ``client_order_id`` preserved so correcting fields does not destroy
      stream-side attribution.
    """
    local_by_id = {f.platform_fill_id: f for fills in local_fills.values() for f in fills}
    platform_by_id = {f.platform_fill_id: f for fills in platform_fills.values() for f in fills}

    missing_locally: list[FillRecord] = []
    drifted: list[FillRecord] = []
    for fill_id, platform_fill in platform_by_id.items():
        local_fill = local_by_id.get(fill_id)
        if local_fill is None:
            missing_locally.append(platform_fill)
        elif (
            local_fill.fill_quantity != platform_fill.fill_quantity
            or local_fill.fill_price != platform_fill.fill_price
        ):
            drifted.append(replace(platform_fill, client_order_id=local_fill.client_order_id))

    extra_locally_ids = [fill_id for fill_id in local_by_id if fill_id not in platform_by_id]
    return missing_locally, extra_locally_ids, drifted


@dataclass(frozen=True, slots=True)
class _ReconcileContext:
    """Platform and local snapshots carried from the gather phase into the
    apply phase so resolution never re-fetches per mismatch."""

    window_start: datetime
    fill_compare_end: datetime
    local_positions: list[Position]
    local_balances: dict[str, Balance]
    local_orders: dict[str, OrderRecord]
    local_fills: dict[str, list[FillRecord]]
    platform_positions: list[Position] | None
    platform_balances: dict[str, Balance] | None
    platform_orders: dict[str, OrderRecord] | None
    platform_fills: dict[str, list[FillRecord]] | None


class Engine:
    """Async-native trading engine — the main entry point.

    Construction::

        engine = Engine(
            adapter=BybitAdapter(...),
            state_store=SQLiteStateStore("path/to/db"),  # optional — see below
            get_reference_price=my_price_fn,  # optional
            event_bus=EventBus(),             # optional (auto-created)
            risk_config=RiskConfig(...),      # optional (sensible defaults)
            halt_config=HaltConfig(...),      # optional (auto-halt enabled)
        )
        await engine.connect()

    ``state_store`` is optional (Section 6.2): when omitted, the engine creates
    a ``SQLiteStateStore`` at the auto-derived, user-visible default location
    ``./<project>_data/<platform>_<account>.db`` (relative to the process
    working directory).  The resolved path is always readable at runtime via
    ``engine.state_store.path``.

    Usage::

        order = UnifiedOrder(...)
        result = await engine.place_order(order)
        await engine.disconnect()
    """

    def __init__(
        self,
        adapter: Adapter,
        state_store: StateStore | None = None,
        *,
        get_reference_price: Callable[[Instrument], Decimal | None] | None = None,
        event_bus: EventBus | None = None,
        risk_config: RiskConfig | None = None,
        halt_config: HaltConfig | None = None,
        trailing_config: TrailingConfig | None = None,
        reconcile_interval_seconds: float | None = DEFAULT_RECONCILE_INTERVAL_SECONDS,
        fill_settle_lag_seconds: float = DEFAULT_FILL_SETTLE_LAG_SECONDS,
    ) -> None:
        self._adapter = adapter
        # Section 6.2: the state store is resolved at connect time.  When the
        # user supplies none, one is created at the auto-derived
        # ``./unified_trading_execution_data/<platform>_<account>.db`` location,
        # keyed by the *resolved* account identity (see connect()).  Until then
        # it stays None.  Never hidden, never hardcoded; readable via
        # ``engine.state_store.path`` after connect.
        self._state_store: StateStore | None = state_store
        self._get_reference_price = get_reference_price
        self._event_bus = event_bus or EventBus()
        self._risk_config = risk_config or RiskConfig()
        self._halt_machine = HaltStateMachine(halt_config)
        self._shutdown = False
        # Give the adapter access to core-managed resources it can use before
        # connect (halt machine, event bus).  The state store is attached in
        # connect() once it exists, before the adapter's streams start.
        self._adapter.attach_halt_machine(self._halt_machine)
        self._adapter.attach_event_bus(self._event_bus)

        # Mutable cached state
        self._known_order_ids: set[str] = set()
        self._rate_limit_budget: int = 0
        self._rate_limit_reset_at: datetime | None = None
        self._rate_limit_refresh_lock = asyncio.Lock()
        self._last_connected: bool | None = None
        self._reconcile_task: asyncio.Task[None] | None = None

        # Trailing is constructed on connect, once the store and adapter are
        # ready.  Construction itself never starts the polling worker.
        self._trailing_config = trailing_config or TrailingConfig()
        self._trailing_manager: TrailingManager | None = None
        self._trailing_worker: TrailingWorker | None = None
        self._trailing_worker_lock = asyncio.Lock()
        self._trailing_ready = False

        # Periodic reconciliation (on by default; None disables it).
        if reconcile_interval_seconds is not None and reconcile_interval_seconds <= 0:
            raise ValueError(
                f"reconcile_interval_seconds must be > 0 or None, got {reconcile_interval_seconds}"
            )
        self._reconcile_interval_seconds = reconcile_interval_seconds
        if fill_settle_lag_seconds < 0:
            raise ValueError(f"fill_settle_lag_seconds must be >= 0, got {fill_settle_lag_seconds}")
        self._fill_settle_lag_seconds = fill_settle_lag_seconds
        self._reconcile_loop_task: asyncio.Task[None] | None = None
        self._trailing_integrity_task: asyncio.Task[None] | None = None
        # Serialises manual / reconnect / periodic reconciles so they never
        # run concurrently and never mutate the mirror at the same time.
        self._reconcile_lock = asyncio.Lock()
        # Fire-and-forget persistence tasks scheduled from synchronous
        # EventBus handlers.  Hold a strong reference so the loop cannot
        # garbage-collect a task before it writes its DB record.
        self._background_tasks: set[asyncio.Task[None]] = set()

        # Wire up state-mirror subscriptions
        self._event_bus.subscribe(FillEvent, self._on_fill)
        self._event_bus.subscribe(OrderStatusEvent, self._on_order_status)
        self._event_bus.subscribe(PositionUpdateEvent, self._on_position_update)
        self._event_bus.subscribe(BalanceUpdateEvent, self._on_balance_update)
        self._event_bus.subscribe(ConnectionStateEvent, self._on_connection_state)
        self._event_bus.subscribe(AccountChangedEvent, self._on_account_changed)
        self._event_bus.subscribe(TrailingStateEvent, self._on_trailing_state)

    # ── Lifecycle ──────────────────────────────────────────────────

    async def connect(self) -> None:
        """Connect the adapter, initialise the state store, seed caches."""
        # Resolve the state store before the adapter's streams start.  If the
        # user supplied no store, one is derived from the *resolved* account
        # identity — so two accounts of the same platform never share a file.
        # The store is attached to the adapter first, so websocket handlers
        # (which may persist intent / halt state) see it from the first message.
        account_id = await self._resolve_account_id()
        if self._state_store is None:
            self._state_store = SQLiteStateStore(
                default_state_store_path(self._adapter.platform_name, account_id)
            )
        self._adapter.attach_state_store(self._state_store)

        await self._store.initialize()
        await self._store.bind_owner(self._adapter.platform_name, account_id)
        await self._adapter.connect()

        # Seed the position/balance mirror from platform truth so read-throughs
        # (get_positions / get_balance) reflect the platform before the first
        # reconciliation pass.  Best-effort: never raises.
        await self._seed_local_mirror()

        # Resolve submissions left outstanding by a crash or ambiguous failure
        # before exposing the engine. An unresolved intent halts its instrument.
        await self._recover_outstanding_intents()

        # Seed known order IDs from existing state
        try:
            existing = await self._store.query_orders(limit=100_000)
            self._known_order_ids = {o.client_order_id for o in existing}
        except Exception:
            logger.warning("Could not seed known_order_ids from state store")

        # Restore any halts that were active when the engine last shut down
        # (Section 6.4) so a restart never silently drops a protective halt.
        await self._restore_halts_from_store()

        # Fetch initial rate limits
        await self._refresh_rate_limits()

        # Restore trailing protection before returns/loops expose the engine.
        await self._start_trailing()

        # Start the optional periodic reconciliation loop, if enabled.
        if self._reconcile_interval_seconds is not None:
            self._reconcile_loop_task = asyncio.ensure_future(self._reconcile_loop())

        # Integrity has its own cadence so protection is still checked when the
        # reconcile loop is disabled.
        self._trailing_integrity_task = asyncio.ensure_future(self._trailing_integrity_loop())

    async def _resolve_account_id(self) -> str:
        """Resolve the canonical platform account identity for store-path keying.

        Adapters whose configured label is not itself a unique platform identity
        (e.g. Bybit) override ``resolve_account_id`` to fetch the real id.  It
        must degrade gracefully rather than raise, but a defensive fallback to
        the configured ``account_id`` keeps connect() alive even on a misbehaving
        implementation.
        """
        try:
            return await self._adapter.resolve_account_id()
        except Exception:
            logger.warning("Could not resolve account id; falling back to configured account_id")
            return self._adapter.account_id

    async def _seed_local_mirror(self) -> None:
        """Import platform positions/balances into the mirror on connect.

        The mirror otherwise starts empty (or stale) until the first
        reconciliation pass, so a fresh connect would report no positions and
        zero balances to read-through queries.  This seeds both datasets
        immediately after the adapter is connected.  It is deliberately
        best-effort — an unsupported dataset (``NotImplementedError``) is
        skipped and any other failure is logged, never raised — so a flaky
        platform call cannot take :meth:`connect` down.
        """
        positions: list[Position] | None = None
        try:
            positions = await self._adapter.fetch_positions()
        except NotImplementedError:
            pass
        except Exception:
            logger.warning("Could not seed positions from platform on connect", exc_info=True)

        if positions:
            for pos in positions:
                try:
                    await self._store.upsert_position(pos)
                except Exception:
                    logger.exception("Failed to seed position %s", pos.position_id)

        balances: dict[str, Balance] | None = None
        try:
            balances = await self._adapter.fetch_balances()
        except NotImplementedError:
            pass
        except Exception:
            logger.warning("Could not seed balances from platform on connect", exc_info=True)

        if balances:
            for bal in balances.values():
                try:
                    await self._store.upsert_balance(bal)
                except Exception:
                    logger.exception("Failed to seed balance %s", bal.currency)

    def _on_connection_state(self, event: ConnectionStateEvent) -> None:
        """Trigger an automatic reconcile when the connection re-establishes.

        Section 6.1: reconciliation is triggered immediately after any
        reconnect, since a dropped connection is the highest-risk window for
        drift.  This is the core-side half of that contract — adapters only
        publish ``ConnectionStateEvent``; they never call ``reconcile``.

        The first connect is not treated as a reconnect: ``_last_connected`` is
        None before the adapter's initial ``connected=True``, and we only react
        on a False -> True transition we have observed ourselves.
        """
        if self._shutdown:
            return
        if event.connected and self._last_connected is False:
            # Already have one reconciliation in flight — don't stack them.
            if self._reconcile_task is None or self._reconcile_task.done():
                self._reconcile_task = asyncio.ensure_future(self._reconcile_on_reconnect())
        self._last_connected = event.connected

    async def _reconcile_on_reconnect(self) -> None:
        """Best-effort reconcile after a reconnect; never fatal on failure."""
        try:
            await self.reconcile()
        except Exception:
            logger.exception("Automatic reconciliation after reconnect failed")
            return
        if self._trailing_manager is not None and not self._trailing_ready:
            try:
                await self._rehydrate_trailing(self._trailing_manager)
            except Exception:
                logger.exception("Trailing rehydration after reconnect failed")

    async def _start_trailing(self) -> None:
        """Reconcile (when needed), rehydrate, and start the worker if required."""
        manager = self._trailing_manager
        if manager is None:
            manager = TrailingManager(
                adapter=self._adapter,
                state_store=self._store,
                halt_machine=self._halt_machine,
                reserve_rate_limit=self.reserve_rate_limit,
                event_bus=self._event_bus,
                config=self._trailing_config,
            )
            self._trailing_manager = manager
            self._trailing_worker = TrailingWorker(manager, self._adapter, self._trailing_config)

        active = await manager.list(active_only=True)
        if not active:
            await manager.rehydrate(positions=[])
            self._trailing_ready = True
            await self._sync_trailing_worker()
            return

        # A clean reconciliation alone does not prove the position dataset was
        # fetched, so rehydration also takes a direct snapshot below.
        try:
            await self.reconcile()
        except Exception:
            logger.warning("Trailing rehydration deferred: reconciliation failed", exc_info=True)
            return
        if not self._trailing_ready:
            await self._rehydrate_trailing(manager)

    async def _rehydrate_trailing(self, manager: TrailingManager) -> None:
        """Restore active trailing states from a direct position snapshot."""
        try:
            snapshot = await self._adapter.fetch_positions()
        except Exception:
            logger.warning("Trailing rehydration deferred: position snapshot failed", exc_info=True)
            return
        try:
            await manager.rehydrate(positions=snapshot)
        except Exception:
            logger.warning("Trailing rehydration deferred", exc_info=True)
            return

        self._trailing_ready = True
        await self._sync_trailing_worker()

    async def _reconcile_loop(self) -> None:
        """Periodic reconciliation loop (only runs when the user opted in).

        Runs until shutdown.  Each pass is best-effort: a failed pass (e.g. a
        transient platform error) is logged and retried on the next tick.  The
        loop skips while the adapter is disconnected, since the reconnect path
        already triggers a reconcile on re-establishment.
        """
        interval = self._reconcile_interval_seconds
        if interval is None:
            return
        while True:
            if self._shutdown:
                break
            try:
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                break
            if not self._adapter.is_connected:
                continue
            try:
                await self.reconcile()
            except Exception:
                logger.warning("Periodic reconciliation failed", exc_info=True)

    async def _trailing_integrity_loop(self) -> None:
        """Run the trailing integrity pass on its own cadence."""
        while not self._shutdown:
            try:
                await asyncio.sleep(DEFAULT_TRAILING_INTEGRITY_INTERVAL_SECONDS)
            except asyncio.CancelledError:
                break
            await self._run_trailing_integrity_once()

    async def _run_trailing_integrity_once(self) -> None:
        """Run one integrity pass when the manager and adapter are ready."""
        manager = self._trailing_manager
        if manager is None or not self._trailing_ready:
            return
        if not self._adapter.is_connected:
            return
        try:
            await manager.integrity_pass()
        except Exception:
            logger.exception("Trailing integrity pass failed")

    async def disconnect(self) -> None:
        """Disconnect the adapter gracefully."""
        await self._stop_trailing_worker()
        await self._adapter.disconnect()

    async def _stop_trailing_worker(self) -> None:
        """Stop and await the trailing worker before the adapter goes away."""
        self._trailing_ready = False
        worker = self._trailing_worker
        if worker is not None:
            async with self._trailing_worker_lock:
                await worker.stop()

    async def _sync_trailing_worker(self) -> None:
        """Start or stop the worker to match the active synthetic states.

        Serialized by ``_trailing_worker_lock`` so a terminal state event and a
        new attach cannot race each other into two workers or a cleared stop
        signal.  The readiness check is repeated under the lock because a
        disconnect may have set it while this call was waiting.
        """
        async with self._trailing_worker_lock:
            if self._shutdown or not self._trailing_ready:
                return
            manager = self._trailing_manager
            worker = self._trailing_worker
            if manager is None or worker is None:
                return
            try:
                active = await manager.list(active_only=True)
            except Exception:
                logger.exception("Failed to inspect trailing states for worker sync")
                return
            if any(state.mode is TrailingMode.SYNTHETIC for state in active):
                worker.start()
            elif worker.running:
                await worker.stop()

    async def ashutdown(self) -> None:
        """Ordered teardown: flush audit, disconnect adapter, close state store, mark dead."""
        if self._shutdown:
            return
        self._shutdown = True
        # Step 0 — stop the trailing worker before flushing or disconnecting
        try:
            await self._stop_trailing_worker()
        except Exception:
            logger.exception("Error stopping trailing worker in shutdown")
        # Step 1 — flush pending audit writes to durable storage
        try:
            await self._store.flush()
        except Exception:
            logger.exception("Error during state store flush in shutdown")
        # Step 2 — stop background loops before disconnecting the adapter so
        # an in-flight reconcile/integrity pass cannot hit a closed connector.
        background_tasks = [
            task
            for task in (
                self._reconcile_task,
                self._reconcile_loop_task,
                self._trailing_integrity_task,
            )
            if task is not None and not task.done()
        ]
        for task in background_tasks:
            task.cancel()
        if background_tasks:
            await asyncio.gather(*background_tasks, return_exceptions=True)
        # Step 3 — disconnect adapter gracefully
        try:
            await self._adapter.disconnect()
        except Exception:
            logger.exception("Error during adapter disconnect in shutdown")
        # Step 4 — close state store
        if self._state_store is not None:
            await self._state_store.close()

    def shutdown(self) -> None:
        """Sync wrapper for ashutdown — convenience for sync users."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            asyncio.run(self.ashutdown())
        else:
            future = asyncio.run_coroutine_threadsafe(self.ashutdown(), loop)
            future.result()

    # ── Order operations ───────────────────────────────────────────

    async def place_order(self, order: UnifiedOrder) -> OrderResult:
        """Place an order through the full pipeline.

        1. Fetch / cache instrument spec
        2. Resolve reference price
        3. Refresh rate-limit budget if stale
        4. Run risk-check chain (Section 7)
        5. Check halt state (Section 6.4)
        6. Generate IDs, delegate to adapter
        7. Persist OrderRecord, emit OrderPlacedEvent, write audit trail

        Idempotency (Section 9.2): if the adapter call times out, the engine
        queries the platform for the order status before allowing a retry.
        If the order exists on the platform, it is treated as a success.
        """
        self._check_not_shutdown()

        instrument_spec = await self._get_or_fetch_spec(order.instrument)
        reference_price = self._resolve_reference_price(order.instrument)
        if not await self._refresh_rate_limits_if_stale():
            raise RateLimitError("Unable to refresh the venue rate-limit budget")

        # Capture the ID that will be used — dispatch may generate it
        client_order_id = order.client_order_id

        try:
            result = await dispatch_place_order(
                adapter=self._adapter,
                state_store=self._store,
                event_bus=self._event_bus,
                risk_config=self._risk_config,
                halt_machine=self._halt_machine,
                instrument_spec=instrument_spec,
                reference_price=reference_price,
                known_order_ids=frozenset(self._known_order_ids),
                rate_limit_budget=self._effective_budget(),
                order=order,
            )
        except TimeoutError as exc:
            # Section 9.2: resolve the submission before allowing a retry.
            # A found order is success; authoritative absence re-raises (safe to
            # retry); anything else halts the instrument as unresolved.
            cid = order.client_order_id or client_order_id
            if cid is None:
                raise
            intent = await self._store.get_order_submission_intent(cid)
            if intent is None:
                # A custom store without intent persistence: keep the legacy
                # lookup so existing backends keep working.
                existing = await self._adapter.get_order_by_client_id(cid)
                if existing is not None:
                    self._known_order_ids.add(existing.client_order_id)
                    return existing
                raise

            resolution = await self._probe_submission(intent)
            if resolution.kind is OrderResolutionKind.FOUND:
                recovered = await self._apply_resolution(intent, resolution)
                if recovered is not None:
                    logger.info(
                        "Timeout on place_order for %s — order exists on platform, "
                        "treating as success (status=%s)",
                        cid,
                        recovered.status.value,
                    )
                    if recovered.filled_quantity > 0:
                        await self._seed_position_after_fill(intent.instrument)
                    return recovered
            if resolution.kind is OrderResolutionKind.ABSENT:
                await self._apply_resolution(intent, resolution)
                raise

            await self._store_intent_state(
                intent,
                OrderSubmissionState.UNKNOWN,
                detail=resolution.detail or "venue outcome unproven",
            )
            await self._enter_halt(
                scope="instrument",
                instrument=intent.instrument,
                reason=UNRESOLVED_ORDER_SUBMISSION_REASON,
                detail=f"submission {intent.client_order_id} unresolved: {resolution.detail}",
                corr_id=intent.correlation_id,
                timestamp=_utcnow(),
            )
            raise OrderSubmissionUnresolvedError(
                f"order submission {intent.client_order_id} could not be resolved: "
                f"{resolution.detail or 'venue outcome unproven'}"
            ) from exc

        self._known_order_ids.add(result.client_order_id)
        self._rate_limit_budget -= 1

        # A synchronously-filled order's position leg can lag the fill on the
        # WS by a beat; seed it now so a reconcile running in that gap cannot
        # flag a phantom position mismatch (and enter a false instrument halt).
        if result.filled_quantity > 0:
            await self._seed_position_after_fill(order.instrument)

        return result

    async def modify_order(self, modification: OrderModification) -> OrderResult:
        """Modify an existing order — risk-checked before dispatch."""
        self._check_not_shutdown()

        existing = await self._store.get_order(modification.client_order_id)
        if existing is None:
            from unified_trading_execution.errors import OrderNotFoundError

            raise OrderNotFoundError(modification.client_order_id)

        reference_price = self._resolve_reference_price(existing.instrument)
        if not await self._refresh_rate_limits_if_stale():
            raise RateLimitError("Unable to refresh the venue rate-limit budget")

        # Exclude the order being modified from the duplicate check
        mod_known_ids = self._known_order_ids - {modification.client_order_id}

        result = await dispatch_modify_order(
            adapter=self._adapter,
            state_store=self._store,
            event_bus=self._event_bus,
            risk_config=self._risk_config,
            halt_machine=self._halt_machine,
            get_instrument_spec=self._get_or_fetch_spec,
            reference_price=reference_price,
            known_order_ids=frozenset(mod_known_ids),
            rate_limit_budget=self._effective_budget(),
            modification=modification,
        )

        self._rate_limit_budget -= 1
        return result

    async def cancel_order(self, client_order_id: str) -> OrderResult:
        """Cancel an order by its client_order_id.

        Cancel is always permitted — no risk checks, no halt checks.
        """
        self._check_not_shutdown()

        result = await dispatch_cancel_order(
            adapter=self._adapter,
            state_store=self._store,
            event_bus=self._event_bus,
            client_order_id=client_order_id,
        )

        return result

    async def get_order(self, client_order_id: str) -> OrderResult | None:
        """Query an order's current status from the platform."""
        self._check_not_shutdown()
        return await self._adapter.get_order_by_client_id(client_order_id)

    # ── Instrument metadata ────────────────────────────────────────

    async def fetch_instrument_spec(self, instrument: Instrument) -> InstrumentSpec:
        """Fetch and cache trading rules for an instrument."""
        self._check_not_shutdown()
        return await self._get_or_fetch_spec(instrument)

    # ── Reconciliation ─────────────────────────────────────────────

    async def reconcile(self) -> ReconciliationResult:
        """Run a full reconciliation pass: compare local mirror against platform.

        1. Gather local state from the state store
        2. Gather platform state from the adapter (if supported)
        3. Detect mismatches via the pure reconcile() function
        4. Apply resolution per case (Section 6.3) using carried snapshots
        5. Advance the "clean through" watermark only on a clean pass
        6. Publish ReconciliationCompleteEvent and persist audit record
        7. Enter or clear halts based on result

        A supported dataset that fails to fetch aborts the whole pass with
        ``ReconciliationError`` (fail loud) before any mutation, so a transient
        platform error is never mistaken for "no drift".  An unsupported dataset
        (``NotImplementedError``) is skipped entirely.
        """
        self._check_not_shutdown()
        async with self._reconcile_lock:
            return await self._reconcile_locked()

    async def _reconcile_locked(self) -> ReconciliationResult:
        import time

        t0 = time.monotonic()

        # Retry submissions still outstanding from a crash or ambiguous call.
        # A now-resolved intent releases its unresolved-submission halt; one
        # that remains unresolved stays halted.
        await self._recover_outstanding_intents(enter_halt=False)

        # Watermark ("clean through"): gates the fill window.  Forward-only
        # bootstrap — on the first pass there is no persisted watermark, so we
        # treat "now" as the clean point and compare only fills newer than it.
        # Positions/balances/open-orders are always full current snapshots.
        now = _utcnow()
        watermark = await self._store.get_reconcile_watermark()
        if watermark is None:
            watermark = now
        window_start = watermark

        # Fill settle lag: the execution stream can land a fill a beat after
        # the REST snapshot already sees it.  Compare only fills older than
        # ``fill_compare_end`` so a still-in-flight fill is never flagged as a
        # phantom ``partial_fill`` (and its WS event, when it lands, reconciles
        # cleanly next pass).  With a lag of 0 the boundary degenerates to
        # ``now`` — fills are compared up to the pass start.
        fill_compare_end = now - timedelta(seconds=self._fill_settle_lag_seconds)

        # -- 1. Gather local state --
        local_positions = await self._gather_local_positions()
        local_balances = await self._gather_local_balances()
        local_orders_list = await self._store.query_open_orders(limit=100_000)
        local_orders = {o.client_order_id: o for o in local_orders_list}
        local_fills_list = await self._store.query_fills(
            limit=100_000, start=window_start, end=fill_compare_end
        )
        local_fills: dict[str, list[FillRecord]] = {}
        for f in local_fills_list:
            local_fills.setdefault(f.client_order_id, []).append(f)

        # -- 2. Gather platform state (tri-state; may raise ReconciliationError) --
        platform_positions = await self._fetch_platform_positions()
        platform_balances = await self._fetch_platform_balances()
        platform_orders = await self._fetch_platform_orders()
        platform_fills = await self._fetch_platform_fills(since=window_start)
        if platform_fills is not None:
            # Bound the platform side to the same window as the local side so
            # both snapshots cover the identical range — an adapter that
            # ignores ``since`` must not have pre-watermark fills inserted as
            # "missing" or post-lag fills compared as drift.
            settled_fills: dict[str, list[FillRecord]] = {}
            for cid, fills in platform_fills.items():
                kept = [f for f in fills if window_start <= f.fill_timestamp <= fill_compare_end]
                if kept:
                    settled_fills[cid] = kept
            platform_fills = settled_fills

        # -- 3. Detect mismatches --
        result = reconcile(
            local_positions=local_positions,
            platform_positions=platform_positions,
            local_balances=local_balances,
            platform_balances=platform_balances,
            local_orders=local_orders,
            platform_orders=platform_orders,
            local_fills=local_fills,
            platform_fills=platform_fills,
        )

        duration_ms = (time.monotonic() - t0) * 1000

        # -- 4. Apply resolution using the already-fetched snapshots --
        context = _ReconcileContext(
            window_start=window_start,
            fill_compare_end=fill_compare_end,
            local_positions=local_positions,
            local_balances=local_balances,
            local_orders=local_orders,
            local_fills=local_fills,
            platform_positions=platform_positions,
            platform_balances=platform_balances,
            platform_orders=platform_orders,
            platform_fills=platform_fills,
        )
        await self._apply_reconciliation_result(result, context)

        # -- 5. Advance watermark only on a clean pass --
        # The watermark trails ``now`` by the settle lag, so the trailing
        # in-flight tail is re-checked next pass once its WS event has landed.
        if result.is_clean:
            await self._store.set_reconcile_watermark(fill_compare_end)

        # -- 6. Publish + audit --
        corr_id = _new_id()
        timestamp = _utcnow()

        self._event_bus.publish(
            ReconciliationCompleteEvent(
                event_id=_new_id(),
                timestamp=timestamp,
                adapter_name=self._adapter.platform_name,
                account_id=self._adapter.account_id,
                correlation_id=corr_id,
                mismatches=result.all_mismatches,
            )
        )

        await self._store.write_reconciliation_event(
            ReconciliationEvent(
                event_id=_new_id(),
                timestamp=timestamp,
                adapter_name=self._adapter.platform_name,
                account_id=self._adapter.account_id,
                correlation_id=corr_id,
                mismatches=result.all_mismatches,
                duration_ms=duration_ms,
            )
        )

        # -- 7. Halt management --
        await self._manage_halt_state(result, corr_id, timestamp)

        # -- 8. Adapter-owned user intent reconciliation --
        # Adapters that manage adapter-owned intent (e.g. Bybit leverage /
        # margin mode) detect and correct drift here.
        await self._adapter.reconcile_user_intent()

        # -- 9. Trailing rehydration retry / integrity pass --
        # Runs after every reconcile, clean or not.  The reconcile loop and the
        # independent trailing integrity timer both trigger passes; reconnect
        # triggers a reconcile as well.  While rehydration is still pending,
        # retry it; once ready, verify venue protection.
        manager = self._trailing_manager
        if manager is not None:
            if not self._trailing_ready:
                try:
                    await self._rehydrate_trailing(manager)
                except Exception:
                    logger.exception("Trailing rehydration retry failed")
            else:
                try:
                    await manager.integrity_pass()
                except Exception:
                    logger.exception("Trailing integrity pass failed")

        return result

    async def _gather_local_positions(self) -> list[Position]:
        """Return all open position legs from the live state mirror."""
        return await self._store.query_positions(limit=100_000)

    async def _gather_local_balances(self) -> dict[str, Balance]:
        """Discover all balances by scanning balance history."""
        history = await self._store.query_balances(limit=100_000)
        result: dict[str, Balance] = {}
        for bal in history:
            if bal.currency not in result:
                result[bal.currency] = bal
        return result

    async def _fetch_platform_positions(self) -> list[Position] | None:
        """Fetch platform positions (tri-state).

        ``NotImplementedError`` → unsupported (None, skip comparison).
        Any other error → fail loud (abort the whole pass, no mutation).
        """
        try:
            return await self._adapter.fetch_positions()
        except NotImplementedError:
            return None
        except Exception as exc:
            raise ReconciliationError(f"Failed to fetch platform positions: {exc}") from exc

    async def _fetch_platform_balances(self) -> dict[str, Balance] | None:
        """Fetch platform balances (tri-state)."""
        try:
            return await self._adapter.fetch_balances()
        except NotImplementedError:
            return None
        except Exception as exc:
            raise ReconciliationError(f"Failed to fetch platform balances: {exc}") from exc

    async def _fetch_platform_orders(self) -> dict[str, OrderRecord] | None:
        """Fetch platform open orders (tri-state)."""
        try:
            return await self._adapter.fetch_open_orders()
        except NotImplementedError:
            return None
        except Exception as exc:
            raise ReconciliationError(f"Failed to fetch platform open orders: {exc}") from exc

    async def _fetch_platform_fills(
        self, *, since: datetime | None
    ) -> dict[str, list[FillRecord]] | None:
        """Fetch platform fills since *since* (tri-state)."""
        try:
            return await self._adapter.fetch_fills(since=since)
        except NotImplementedError:
            return None
        except Exception as exc:
            raise ReconciliationError(f"Failed to fetch platform fills: {exc}") from exc

    async def _apply_reconciliation_result(
        self, result: ReconciliationResult, context: _ReconcileContext
    ) -> None:
        """Apply resolution per mismatch case (Section 6.3) using carried snapshots.

        Resolution never re-fetches platform state — it uses the snapshots
        gathered at the start of the pass.  Position/balance drift triggers a
        full sync of that dataset (platform truth imported, local-only entries
        zeroed).  Orphan and partial-fill corrections are surgical.
        """
        # Position mismatches: platform is authoritative.  Platform legs are
        # upserted and local-only legs are deleted (closed, not zeroed).
        if result.position_mismatches and context.platform_positions is not None:
            try:
                platform_keys = {(p.instrument, p.position_id) for p in context.platform_positions}
                for pos in context.platform_positions:
                    await self._store.upsert_position(pos)
                for local in context.local_positions:
                    if (local.instrument, local.position_id) not in platform_keys:
                        if local.position_id is not None:
                            await self._store.delete_position(local.instrument, local.position_id)
            except Exception:
                logger.exception("Failed to sync positions to platform truth")

        # Balance mismatches: platform is authoritative.  Local-only currencies
        # are zeroed.
        if result.balance_mismatches and context.platform_balances is not None:
            try:
                for bal in context.platform_balances.values():
                    await self._store.upsert_balance(bal)
                for cur in context.local_balances:
                    if cur not in context.platform_balances:
                        await self._store.upsert_balance(
                            Balance(
                                currency=cur,
                                free=Decimal("0"),
                                used=Decimal("0"),
                                total=Decimal("0"),
                                updated_at=_utcnow(),
                            )
                        )
            except Exception:
                logger.exception("Failed to sync balances to platform truth")

        # Orphan on platform: import into local.
        for order in result.orphan_orders_on_platform:
            try:
                await self._store.upsert_order(order)
            except Exception:
                logger.exception("Failed to import orphan order %s", order.client_order_id)

        # Orphan in local: remove from the open mirror.  The append-only
        # order_history snapshot preserves the lifecycle record.  A GTD order
        # whose expiry has passed is first marked EXPIRED so its terminal
        # transition is recorded — otherwise it would look like it simply
        # vanished while still OPEN.
        if result.orphan_orders_in_local:
            now = _utcnow()
            for client_order_id in result.orphan_orders_in_local:
                local_order = context.local_orders.get(client_order_id)
                if (
                    local_order is not None
                    and local_order.time_in_force == TimeInForce.GTD
                    and local_order.expire_at is not None
                    and local_order.expire_at <= now
                ):
                    try:
                        await self._store.upsert_order(
                            replace(local_order, status=OrderStatus.EXPIRED, updated_at=now)
                        )
                    except Exception:
                        logger.exception(
                            "Failed to record EXPIRED for orphan order %s", client_order_id
                        )
            try:
                await self._store.delete_orders_by_client_ids(result.orphan_orders_in_local)
            except Exception:
                logger.exception("Failed to remove orphan orders from local mirror")
            else:
                for client_order_id in result.orphan_orders_in_local:
                    logger.info("Removed orphan order %s from local mirror", client_order_id)

        # Fill discrepancies: surgical correction per venue execution id.  The
        # snapshots are already bounded to the watermark window, so corrections
        # never disturb pre-watermark history or the still-in-flight tail.
        # Attribution drift between the WS and REST paths is a non-event: the
        # same ``platform_fill_id`` under different client_order_ids matches
        # and is left untouched.
        if result.partial_fill_discrepancies and context.platform_fills is not None:
            missing_locally, extra_locally_ids, drifted = _fill_id_drift(
                context.local_fills, context.platform_fills
            )
            for fill in missing_locally + drifted:
                try:
                    stamped = await self._stamp_fill_correlation(fill)
                    await self._store.upsert_fill(stamped)
                except Exception:
                    logger.exception("Failed to correct fill %s", fill.platform_fill_id)
            if extra_locally_ids:
                try:
                    await self._store.delete_fills_by_platform_fill_ids(extra_locally_ids)
                except Exception:
                    logger.exception("Failed to remove stale fills from local mirror")

    async def _manage_halt_state(
        self,
        result: ReconciliationResult,
        corr_id: str,
        timestamp: datetime,
    ) -> None:
        """Enter halts on position mismatches, clear halts that reconciled.

        Instrument halts are cleared *targeted*: as soon as a halted
        instrument's position no longer mismatches in a pass, it is released —
        independent of the global ``is_clean`` flag.  Balance, orphan and
        partial-fill drift must never pin an instrument halt open: balance is
        settled-cash only (see ``reconcile``), and the others are corrected
        without halting.  The account-scoped halt (account change) is only
        released on a fully clean pass or manually.
        """
        mismatched_instruments = {
            m.instrument for m in result.position_mismatches if m.instrument is not None
        }

        # 1. Targeted instrument-halt clear — a halted instrument whose
        #    position reconciled this pass is released immediately.
        for entry in list(self._halt_machine.active_halts()):
            if entry.scope != "instrument" or entry.instrument is None:
                continue
            if entry.reason == UNRESOLVED_ORDER_SUBMISSION_REASON:
                continue  # clears only when the submission itself resolves
            if entry.instrument in mismatched_instruments:
                continue  # still mismatched — keep halted
            await self._clear_halt(entry.scope, entry.instrument, corr_id, timestamp)

        # 2. Enter halts for any (new) position disagreement.  ``enter_halt``
        #    is idempotent and honours ``auto_halt_enabled``.
        for mismatch in result.position_mismatches:
            if mismatch.instrument is None:
                continue  # defensive: position mismatches always carry an instrument
            await self._enter_halt(
                scope="instrument",
                instrument=mismatch.instrument,
                reason=mismatch.mismatch_type,
                detail=f"local={mismatch.local_value} platform={mismatch.platform_value}",
                corr_id=corr_id,
                timestamp=timestamp,
            )

        # 3. On a fully clean pass, release anything still halted (the account
        #    halt and any instrument halt not already cleared above).
        if result.is_clean:
            for entry in list(self._halt_machine.active_halts()):
                if entry.reason == UNRESOLVED_ORDER_SUBMISSION_REASON:
                    continue  # a clean pass is not evidence the submission resolved
                await self._clear_halt(entry.scope, entry.instrument, corr_id, timestamp)

    async def _clear_halt(
        self,
        scope: Literal["instrument", "account"],
        instrument: Instrument | None,
        corr_id: str,
        timestamp: datetime,
    ) -> bool:
        """Attempt to clear one halt; publish + persist on success."""
        cleared = self._halt_machine.try_clear_halt(
            scope,
            instrument=instrument,
            reconciliation_is_clean=True,
        )
        if not cleared:
            return False
        self._event_bus.publish(
            HaltClearedEvent(
                event_id=_new_id(),
                timestamp=timestamp,
                adapter_name=self._adapter.platform_name,
                account_id=self._adapter.account_id,
                correlation_id=corr_id,
                scope=scope,
                instrument=instrument,
                cleared_by="automatic",
            )
        )
        await self._store.write_halt_event(
            HaltEvent(
                event_id=_new_id(),
                timestamp=timestamp,
                adapter_name=self._adapter.platform_name,
                account_id=self._adapter.account_id,
                correlation_id=corr_id,
                action="cleared",
                scope=scope,
                instrument=instrument,
                reason="reconciliation_clean",
                detail="",
                cleared_by="automatic",
            )
        )
        await self._persist_halt_clear(scope, instrument)
        return True

    async def _enter_halt(
        self,
        *,
        scope: Literal["instrument", "account"],
        instrument: Instrument | None,
        reason: str,
        detail: str,
        corr_id: str,
        timestamp: datetime,
    ) -> None:
        """Enter a halt and publish/persist the corresponding events."""
        if not self._halt_machine.enter_halt(
            scope=scope, instrument=instrument, reason=reason, detail=detail
        ):
            return
        self._event_bus.publish(
            HaltEnteredEvent(
                event_id=_new_id(),
                timestamp=timestamp,
                adapter_name=self._adapter.platform_name,
                account_id=self._adapter.account_id,
                correlation_id=corr_id,
                scope=scope,
                instrument=instrument,
                reason=reason,
                detail=detail,
            )
        )
        await self._store.write_halt_event(
            HaltEvent(
                event_id=_new_id(),
                timestamp=timestamp,
                adapter_name=self._adapter.platform_name,
                account_id=self._adapter.account_id,
                correlation_id=corr_id,
                action="entered",
                scope=scope,
                instrument=instrument,
                reason=reason,
                detail=detail,
                cleared_by=None,
            )
        )
        await self._persist_halt(scope, instrument, reason, detail)

    async def _restore_halts_from_store(self) -> None:
        """Rehydrate persisted halts into the halt machine (Section 6.4)."""
        try:
            active = await self._store.get_active_halts()
        except Exception:
            logger.warning("Could not restore persisted halts from state store")
            return
        for scope, instrument, reason, detail in active:
            try:
                self._halt_machine.restore_halt(scope, instrument, reason, detail)
            except Exception:
                logger.warning("Could not restore halt (scope=%s) from state store", scope)

    async def _persist_halt(
        self,
        scope: Literal["instrument", "account"],
        instrument: Instrument | None,
        reason: str,
        detail: str,
    ) -> None:
        """Persist an entered halt; best-effort — never breaks the halt itself."""
        try:
            await self._store.upsert_halt(scope, instrument, reason, detail)
        except Exception:
            logger.warning("Failed to persist halt (scope=%s)", scope)

    async def _persist_halt_clear(
        self, scope: Literal["instrument", "account"], instrument: Instrument | None
    ) -> None:
        """Persist a cleared halt; best-effort."""
        try:
            await self._store.delete_halt(scope, instrument)
        except Exception:
            logger.warning("Failed to persist halt clear (scope=%s)", scope)

    # ── Order submission recovery ──────────────────────────────────

    async def _recover_outstanding_intents(self, *, enter_halt: bool = True) -> None:
        """Resolve submissions left outstanding by a crash or ambiguous call.

        Runs on connect (before new exposure) and at the start of every
        reconciliation pass. A found or authoritatively absent intent resolves
        and releases its halt; an indeterminate one stays halted.
        """
        try:
            intents = await self._store.get_unresolved_order_submission_intents()
        except Exception:
            logger.warning("Could not load outstanding order submission intents", exc_info=True)
            return

        for intent in intents:
            if intent.state is OrderSubmissionState.PREPARED:
                # Persisted before the adapter call, so no request can have
                # left. Resolve it instead of probing.
                await self._store_intent_state(
                    intent,
                    OrderSubmissionState.REJECTED,
                    detail="process stopped before dispatch",
                )
                continue

            resolution = await self._probe_submission(intent)
            if resolution.kind is not OrderResolutionKind.INDETERMINATE:
                await self._apply_resolution(intent, resolution)
                continue

            await self._store_intent_state(
                intent,
                OrderSubmissionState.UNKNOWN,
                detail=resolution.detail or "venue outcome unproven",
            )
            if enter_halt:
                await self._enter_halt(
                    scope="instrument",
                    instrument=intent.instrument,
                    reason=UNRESOLVED_ORDER_SUBMISSION_REASON,
                    detail=(
                        f"submission {intent.client_order_id} unresolved: "
                        f"{resolution.detail or 'venue outcome unproven'}"
                    ),
                    corr_id=intent.correlation_id,
                    timestamp=_utcnow(),
                )

    async def _probe_submission(self, intent: OrderSubmissionIntent) -> OrderResolution:
        """Ask the adapter to resolve one intent, never raising on lookup errors."""
        context = OrderRecoveryContext(intent=intent)
        try:
            resolution = await self._adapter.recover_order(context)
        except Exception as exc:
            return OrderResolution(
                kind=OrderResolutionKind.INDETERMINATE,
                detail=f"recovery lookup failed: {type(exc).__name__}: {exc}",
            )
        if resolution.kind is not OrderResolutionKind.INDETERMINATE:
            return resolution
        try:
            snapshot = await self._adapter.fetch_platform_order_snapshot(context)
        except Exception as exc:
            return OrderResolution(
                kind=OrderResolutionKind.INDETERMINATE,
                detail=f"snapshot lookup failed: {type(exc).__name__}: {exc}",
            )
        if snapshot is not None:
            return OrderResolution(kind=OrderResolutionKind.FOUND, snapshot=snapshot)
        return resolution

    async def _apply_resolution(
        self, intent: OrderSubmissionIntent, resolution: OrderResolution
    ) -> OrderResult | None:
        """Persist a resolved intent and return the order result when found."""
        if resolution.kind is OrderResolutionKind.ABSENT:
            await self._store_intent_state(
                intent,
                OrderSubmissionState.RESOLVED,
                detail=resolution.detail or "venue reports no such order",
            )
            await self._clear_intent_halt(intent.instrument)
            return None
        if resolution.kind is OrderResolutionKind.INDETERMINATE:
            await self._store_intent_state(
                intent,
                OrderSubmissionState.UNKNOWN,
                detail=resolution.detail or "venue outcome unproven",
            )
            return None

        result = self._result_from_resolution(intent, resolution)
        existing = await self._store.get_order(intent.client_order_id)
        if existing is None:
            record = self._record_from_intent(intent, result)
            await self._store.upsert_order(record)
            self._event_bus.publish(
                OrderPlacedEvent(
                    event_id=_new_id(),
                    timestamp=_utcnow(),
                    adapter_name=self._adapter.platform_name,
                    account_id=self._adapter.account_id,
                    correlation_id=intent.correlation_id,
                    order=record,
                )
            )
            await self._store.write_audit_event(
                AuditEvent(
                    event_id=_new_id(),
                    timestamp=_utcnow(),
                    adapter_name=self._adapter.platform_name,
                    account_id=self._adapter.account_id,
                    correlation_id=intent.correlation_id,
                    event_type="order.recovered",
                    payload={
                        "client_order_id": intent.client_order_id,
                        "platform_order_id": result.platform_order_id,
                        "status": result.status.value,
                    },
                )
            )
        self._known_order_ids.add(result.client_order_id)
        await self._store_intent_state(
            intent,
            OrderSubmissionState.RESOLVED,
            detail=resolution.detail,
            platform_order_id=result.platform_order_id,
        )
        await self._clear_intent_halt(intent.instrument)
        return result

    async def _store_intent_state(
        self,
        intent: OrderSubmissionIntent,
        state: OrderSubmissionState,
        *,
        detail: str | None = None,
        platform_order_id: str | None = None,
    ) -> None:
        """Best-effort intent transition — recovery must not fail on a write."""
        updated = replace(
            intent,
            state=state,
            updated_at=_utcnow(),
            detail=detail if detail is not None else intent.detail,
            platform_order_id=(
                platform_order_id if platform_order_id is not None else intent.platform_order_id
            ),
        )
        try:
            await self._store.upsert_order_submission_intent(updated)
        except Exception:
            logger.warning(
                "Failed to persist order submission intent %s as %s",
                intent.client_order_id,
                state.value,
            )

    def _result_from_resolution(
        self, intent: OrderSubmissionIntent, resolution: OrderResolution
    ) -> OrderResult:
        if resolution.result is not None:
            return replace(resolution.result, client_order_id=intent.client_order_id)
        snapshot = resolution.snapshot
        assert snapshot is not None, "FOUND resolution must carry a result or snapshot"
        return OrderResult(
            client_order_id=intent.client_order_id,
            platform_order_id=snapshot.platform_order_id,
            status=snapshot.status,
            filled_quantity=snapshot.filled_quantity,
            average_fill_price=snapshot.average_fill_price,
            created_at=intent.submitted_at,
            updated_at=snapshot.updated_at,
        )

    def _record_from_intent(
        self, intent: OrderSubmissionIntent, result: OrderResult
    ) -> OrderRecord:
        return OrderRecord(
            instrument=intent.instrument,
            order_type=intent.order_type,
            side=intent.side,
            quantity=intent.quantity,
            time_in_force=intent.time_in_force,
            client_order_id=intent.client_order_id,
            price=intent.price,
            stop_price=intent.stop_price,
            reduce_only=intent.reduce_only,
            client_tag=intent.client_tag,
            take_profit=intent.take_profit,
            stop_loss=intent.stop_loss,
            platform_order_id=result.platform_order_id,
            status=result.status,
            filled_quantity=result.filled_quantity,
            average_fill_price=result.average_fill_price,
            correlation_id=intent.correlation_id,
            created_at=result.created_at,
            updated_at=result.updated_at,
            expire_at=intent.expire_at,
        )

    async def _clear_intent_halt(self, instrument: Instrument) -> None:
        """Release an unresolved-submission halt once its intent resolves.

        A halt for any other reason on the same instrument is left untouched.
        """
        if (
            self._halt_machine.halt_reason("instrument", instrument)
            != UNRESOLVED_ORDER_SUBMISSION_REASON
        ):
            return
        if not self._halt_machine.try_clear_halt(
            "instrument", instrument=instrument, reconciliation_is_clean=True
        ):
            return  # MANUAL mode: the user must clear it
        corr_id = _new_id()
        timestamp = _utcnow()
        self._event_bus.publish(
            HaltClearedEvent(
                event_id=_new_id(),
                timestamp=timestamp,
                adapter_name=self._adapter.platform_name,
                account_id=self._adapter.account_id,
                correlation_id=corr_id,
                scope="instrument",
                instrument=instrument,
                cleared_by="automatic",
            )
        )
        await self._store.write_halt_event(
            HaltEvent(
                event_id=_new_id(),
                timestamp=timestamp,
                adapter_name=self._adapter.platform_name,
                account_id=self._adapter.account_id,
                correlation_id=corr_id,
                action="cleared",
                scope="instrument",
                instrument=instrument,
                reason="order_submission_resolved",
                detail="",
                cleared_by="automatic",
            )
        )
        await self._persist_halt_clear("instrument", instrument)

    # ── Manual halt clearing ───────────────────────────────────────

    async def clear_halt(
        self,
        scope: Literal["instrument", "account"],
        instrument: Instrument | None = None,
    ) -> bool:
        """Manually clear a halt for the given scope (Section 6.4).

        Works regardless of ``HaltClearMode``: it authorises the clear through
        both state-machine gates (``manual_clear`` for MANUAL mode and
        ``reconciliation_is_clean`` for AUTOMATIC mode) so an explicit user
        request always clears.  Returns True if a halt was actually cleared.
        """
        self._check_not_shutdown()
        cleared = self._halt_machine.try_clear_halt(
            scope,
            instrument=instrument,
            reconciliation_is_clean=True,
            manual_clear=True,
        )
        if cleared:
            corr_id = _new_id()
            timestamp = _utcnow()
            self._event_bus.publish(
                HaltClearedEvent(
                    event_id=_new_id(),
                    timestamp=timestamp,
                    adapter_name=self._adapter.platform_name,
                    account_id=self._adapter.account_id,
                    correlation_id=corr_id,
                    scope=scope,
                    instrument=instrument,
                    cleared_by="manual",
                )
            )
            await self._store.write_halt_event(
                HaltEvent(
                    event_id=_new_id(),
                    timestamp=timestamp,
                    adapter_name=self._adapter.platform_name,
                    account_id=self._adapter.account_id,
                    correlation_id=corr_id,
                    action="cleared",
                    scope=scope,
                    instrument=instrument,
                    reason="manual_clear",
                    detail="",
                    cleared_by="manual",
                )
            )
            await self._persist_halt_clear(scope, instrument)
        return cleared

    # ── State mirror access ────────────────────────────────────────

    async def get_positions(self, instrument: Instrument) -> list[Position]:
        """Return every open position leg for an instrument from the local mirror.

        A hedging account yields one entry per leg, each with its own
        ``position_id``.  A netted account yields a single entry.  Use
        :meth:`get_net_position` when you want one netted value.

        Args:
            instrument: The instrument to read.

        Returns:
            The open legs for the instrument; an empty list when flat.
        """
        return await self._store.get_positions(instrument)

    async def get_net_position(self, instrument: Instrument) -> Position | None:
        """Return the netted open position for an instrument, or ``None`` when flat.

        Args:
            instrument: The instrument to read.

        Returns:
            The netted leg, or ``None`` when there is no open position.
        """
        return await self._store.get_net_position(instrument)

    async def get_balance(self, currency: str) -> Balance | None:
        """Return the current balance for a currency from the local mirror.

        Args:
            currency: The currency to read, for example ``"USDT"``.

        Returns:
            The balance, or ``None`` when the currency is unknown.
        """
        return await self._store.get_balance(currency)

    # ── History accessors ──────────────────────────────────────────

    async def get_order_history(
        self,
        instrument: Instrument | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[OrderRecord]:
        """Return persisted order lifecycle records, newest activity last.

        Args:
            instrument: Restrict to one instrument when set.
            start: Lower bound on the record time; ``None`` for no bound.
            end: Upper bound on the record time; ``None`` for no bound.

        Returns:
            Matching order records from the state store.
        """
        return await self._store.query_orders(
            instrument=instrument,
            start=start,
            end=end,
        )

    async def get_fill_history(
        self,
        instrument: Instrument | None = None,
        position_id: str | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[FillRecord]:
        """Return persisted fills, optionally scoped to an instrument or leg.

        Args:
            instrument: Restrict to one instrument when set.
            position_id: Restrict to one position leg when set.
            start: Lower bound on the fill time; ``None`` for no bound.
            end: Upper bound on the fill time; ``None`` for no bound.

        Returns:
            Matching fill records from the state store.
        """
        return await self._store.query_fills(
            instrument=instrument,
            position_id=position_id,
            start=start,
            end=end,
        )

    async def get_balance_history(
        self,
        currency: str | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[Balance]:
        """Return persisted balance snapshots over time.

        Args:
            currency: Restrict to one currency when set.
            start: Lower bound on the snapshot time; ``None`` for no bound.
            end: Upper bound on the snapshot time; ``None`` for no bound.

        Returns:
            Matching balance snapshots from the state store.
        """
        return await self._store.query_balances(
            currency=currency,
            start=start,
            end=end,
        )

    async def get_reconciliation_events(
        self,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[ReconciliationEvent]:
        """Return the audit record of every reconciliation pass.

        Each record carries the mismatches found and the pass duration.  An
        empty mismatch tuple means the pass was clean.

        Args:
            start: Lower bound on the pass time; ``None`` for no bound.
            end: Upper bound on the pass time; ``None`` for no bound.

        Returns:
            Matching reconciliation records from the state store.
        """
        return await self._store.query_reconciliation_events(
            start=start,
            end=end,
        )

    async def get_halt_events(
        self,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[HaltEvent]:
        """Return the audit record of every halt entry and clear.

        Args:
            start: Lower bound on the event time; ``None`` for no bound.
            end: Upper bound on the event time; ``None`` for no bound.

        Returns:
            Matching halt records from the state store.
        """
        return await self._store.query_halt_events(
            start=start,
            end=end,
        )

    async def get_audit_events(
        self,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[AuditEvent]:
        """Return the audit record of order placed, modified, and cancelled events.

        Args:
            start: Lower bound on the event time; ``None`` for no bound.
            end: Upper bound on the event time; ``None`` for no bound.

        Returns:
            Matching audit records from the state store.
        """
        return await self._store.query_audit_events(
            start=start,
            end=end,
        )

    # ── Properties ─────────────────────────────────────────────────

    @property
    def event_bus(self) -> EventBus:
        """The bus adapters and the engine publish events on.

        Subscribe to typed events here.  The engine attaches this bus to the
        adapter during construction, so every translated event flows through it.
        """
        return self._event_bus

    @property
    def state_store(self) -> StateStore | None:
        """The state store, or ``None`` until :meth:`connect` resolves it.

        When no store is supplied at construction, the engine creates one on
        first connect keyed by the resolved account identity — so this is None
        before connect in that case.  A caller-supplied store is available
        immediately.
        """
        return self._state_store

    @property
    def _store(self) -> StateStore:
        """The state store, guaranteed non-None once :meth:`connect` has run.

        Internal narrowing helper: every store access outside ``connect`` /
        ``ashutdown`` goes through this so the store's deferral to connect is
        invisible to the rest of the engine.  Reaching it before connect (or
        after shutdown) is a programming error, not a recoverable condition.
        """
        store = self._state_store
        if store is None:
            raise RuntimeError(
                "State store is not initialized; call connect() before using the engine"
            )
        return store

    @property
    def adapter(self) -> Adapter:
        """The platform adapter this engine drives."""
        return self._adapter

    @property
    def halt_machine(self) -> HaltStateMachine:
        """The halt state machine that gates new exposure.

        Use it for read only queries such as ``is_halted``; enter or clear
        halts through reconciliation and :meth:`clear_halt`.
        """
        return self._halt_machine

    @property
    def risk_config(self) -> RiskConfig:
        """The risk thresholds this engine applies before dispatch."""
        return self._risk_config

    @property
    def trailing(self) -> TrailingManager:
        """The trailing manager, available once :meth:`connect` has run."""
        manager = self._trailing_manager
        if manager is None:
            raise PlatformConnectionError("Trailing is not available before connect()")
        return manager

    # ── Adapter method auto-proxy ─────────────────────────────────

    def __getattr__(self, name: str) -> Any:
        """Proxy unknown attribute lookups to the underlying adapter.

        Adapter-specific methods (``fetch_account_leverage``, ``set_leverage``,
        ``fetch_positions``, ...) are not on the ``Adapter`` ABC — they vary by
        platform.  This returns the adapter's coroutine directly (the caller
        awaits it), mirroring how ``SyncEngine`` proxies through its background
        loop.  Core never imports adapter code — resolution is dynamic.
        """
        adapter = self.__dict__.get("_adapter")
        if adapter is None:
            raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")
        method = getattr(adapter, name, None)
        if callable(method):
            return method
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")

    # ── Internal: instrument spec caching ──────────────────────────

    async def _get_or_fetch_spec(self, instrument: Instrument) -> InstrumentSpec:
        """Return the adapter's cached spec — the adapter manages TTL and invalidation."""
        return await self._adapter.fetch_instrument_spec(instrument)

    # ── Internal: reference price resolution ───────────────────────

    def _resolve_reference_price(self, instrument: Instrument) -> Decimal | None:
        if self._get_reference_price is None:
            return None
        return self._get_reference_price(instrument)

    # ── Internal: rate-limit tracking ──────────────────────────────

    def _effective_budget(self) -> int:
        if self._risk_config.rate_limit_budget_override is not None:
            return self._risk_config.rate_limit_budget_override
        return self._rate_limit_budget

    async def _refresh_rate_limits(self) -> bool:
        try:
            rl = await self._adapter.get_rate_limits()
        except Exception as exc:
            logger.warning("Failed to fetch rate limits from adapter: %s", exc)
            return False
        self._rate_limit_budget = rl.remaining
        self._rate_limit_reset_at = rl.reset_at
        return True

    async def _refresh_rate_limits_if_stale(self) -> bool:
        if self._risk_config.rate_limit_budget_override is not None:
            return True
        async with self._rate_limit_refresh_lock:
            if self._rate_limit_reset_at is not None and _utcnow() < self._rate_limit_reset_at:
                return True
            return await self._refresh_rate_limits()

    async def reserve_rate_limit(self) -> bool:
        """Reserve one venue action from the shared rate-limit budget.

        Refresh an unknown or expired window before making the reservation so
        the decision uses current adapter observations and cannot be undone by
        a racing background refresh.
        """
        if self._risk_config.rate_limit_budget_override is not None:
            return self._risk_config.rate_limit_budget_override > 0
        async with self._rate_limit_refresh_lock:
            if (
                self._rate_limit_reset_at is None or _utcnow() >= self._rate_limit_reset_at
            ) and not await self._refresh_rate_limits():
                return False
            if self._rate_limit_budget <= 0:
                return False
            self._rate_limit_budget -= 1
            return True

    # ── Internal: EventBus subscribers (state mirror) ──────────────

    def _schedule(self, awaitable: Awaitable[None]) -> None:
        """Schedule a fire-and-forget coroutine, keeping a strong reference.

        Synchronous EventBus handlers cannot ``await``; they schedule async
        persistence on the running loop.  Without a retained reference the
        task may be garbage-collected before it runs, silently dropping the
        DB write — so we track it until it completes.
        """
        task = asyncio.ensure_future(awaitable)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    def _on_fill(self, event: FillEvent) -> None:
        self._schedule(self._persist_fill(event))

    def _on_order_status(self, event: OrderStatusEvent) -> None:
        self._schedule(self._persist_order_status(event))

    def _on_position_update(self, event: PositionUpdateEvent) -> None:
        self._schedule(self._persist_position(event))
        if self._trailing_ready and self._trailing_manager is not None:
            self._schedule(self._forward_trailing_position(event.position))

    def _on_trailing_state(self, event: TrailingStateEvent) -> None:
        """Start or stop the worker as synthetic states become active or terminal."""
        if self._shutdown or not self._trailing_ready or self._trailing_worker is None:
            return
        if event.mode is not TrailingMode.SYNTHETIC:
            return
        if event.phase == event.previous_phase:
            return
        self._schedule(self._sync_trailing_worker())

    def _on_balance_update(self, event: BalanceUpdateEvent) -> None:
        self._schedule(self._persist_balance(event))

    def _on_account_changed(self, event: AccountChangedEvent) -> None:
        """Enter the account halt synchronously (immediate order block) and
        persist it via the event loop so a restart rehydrates it."""
        self._halt_machine.enter_halt("account", None, "account_changed", event.detail)
        self._schedule(self._persist_account_change(event))

    async def _persist_account_change(self, event: AccountChangedEvent) -> None:
        """Persist the account-change halt (event log + current-state table)."""
        try:
            self._event_bus.publish(
                HaltEnteredEvent(
                    event_id=_new_id(),
                    timestamp=event.timestamp,
                    adapter_name=self._adapter.platform_name,
                    account_id=self._adapter.account_id,
                    correlation_id=None,
                    scope="account",
                    instrument=None,
                    reason="account_changed",
                    detail=event.detail,
                )
            )
            await self._store.write_halt_event(
                HaltEvent(
                    event_id=_new_id(),
                    timestamp=event.timestamp,
                    adapter_name=self._adapter.platform_name,
                    account_id=self._adapter.account_id,
                    correlation_id=None,
                    action="entered",
                    scope="account",
                    instrument=None,
                    reason="account_changed",
                    detail=event.detail,
                    cleared_by=None,
                )
            )
            await self._store.upsert_halt("account", None, "account_changed", event.detail)
        except Exception:
            logger.exception("Failed to persist account-change halt")

    async def _stamp_fill_correlation(self, fill: FillRecord) -> FillRecord:
        """Stamp a fill with the placing action's correlation_id (Section 17.14).

        The adapter can recover only ``client_order_id`` from the deal comment,
        so it cannot know the dispatch-time ``correlation_id``.  The engine
        resolves it here from the persisted order snapshot.  Unknown tickets
        (empty ``client_order_id``, or no local order) keep the adapter's
        ``client_order_id`` fallback.  The fill is then offered to the trailing
        manager so a synthetic trailing exit is not recorded as a plain stop.
        """
        stamped = fill
        if fill.client_order_id:
            try:
                order = await self._store.get_order(fill.client_order_id)
            except Exception:
                logger.exception(
                    "Failed to resolve correlation_id for fill %s", fill.platform_fill_id
                )
            else:
                if order is not None:
                    stamped = replace(fill, correlation_id=order.correlation_id)
        return await self._classify_trailing_fill(stamped)

    async def _classify_trailing_fill(self, fill: FillRecord) -> FillRecord:
        manager = self._trailing_manager
        if manager is None or not self._trailing_ready:
            return fill
        try:
            return await manager.classify_fill(fill)
        except Exception:
            logger.exception("Failed to classify fill %s", fill.platform_fill_id)
            return fill

    async def _persist_fill(self, event: FillEvent) -> None:
        try:
            fill = await self._stamp_fill_correlation(event.fill)
            await self._store.upsert_fill(fill)
        except Exception:
            logger.exception("Failed to persist fill %s", event.event_id)

    async def _persist_order_status(self, event: OrderStatusEvent) -> None:
        order = event.order
        try:
            # The WS order carries only ``client_order_id``; preserve the richer
            # dispatch-time ``correlation_id`` already stored for the order so a
            # status update never overwrites the placing action's trace id.
            existing = await self._store.get_order(order.client_order_id)
            if existing is not None and existing.correlation_id:
                order = replace(order, correlation_id=existing.correlation_id)
            await self._store.upsert_order(order)
        except Exception:
            logger.exception("Failed to persist order status for %s", order.client_order_id)

    async def _persist_position(self, event: PositionUpdateEvent) -> None:
        try:
            position = event.position
            # A zero-quantity update carrying a position_id is a close signal
            # for that leg — delete it rather than store a synthetic flat row.
            if position.quantity == 0 and position.position_id is not None:
                await self._store.delete_position(position.instrument, position.position_id)
            else:
                await self._store.upsert_position(position)
        except Exception:
            logger.exception("Failed to persist position %s", event.event_id)

    async def _forward_trailing_position(self, position: Position) -> None:
        """Forward a position update only when it matches an active state."""
        manager = self._trailing_manager
        if manager is None or not self._trailing_ready:
            return
        try:
            await manager.on_position_update(position)
        except Exception:
            logger.exception(
                "Failed to forward position update to trailing for %s",
                position.position_id,
            )

    async def _persist_balance(self, event: BalanceUpdateEvent) -> None:
        try:
            await self._store.upsert_balance(event.balance)
        except Exception:
            logger.exception("Failed to persist balance %s", event.event_id)

    async def _seed_position_after_fill(self, instrument: Instrument) -> None:
        """Seed the position leg right after a synchronously-filled order.

        The WS ``position`` stream is the primary source of position truth, but
        it can arrive a beat after a synchronous fill.  Pulling the platform's
        own REST snapshot for the filled instrument closes that window for the
        immediately-filled case, so a reconciliation running in the gap cannot
        flag a phantom ``position_quantity`` mismatch (and enter a false
        instrument halt).  Best-effort by design: a fetch or persist failure
        must never fail the order placement that triggered it.
        """
        try:
            positions = await self._adapter.fetch_positions()
        except NotImplementedError:
            return
        except Exception:
            logger.exception(
                "Failed to fetch positions to seed after fill for %s", instrument.symbol
            )
            return
        for position in positions:
            if position.instrument != instrument:
                continue
            try:
                await self._store.upsert_position(position)
            except Exception:
                logger.exception("Failed to seed position after fill for %s", instrument.symbol)

    # ── Internal: guards ───────────────────────────────────────────

    def _check_not_shutdown(self) -> None:
        if self._shutdown:
            raise EngineShutdownError("Engine has been shut down and is permanently unusable.")
