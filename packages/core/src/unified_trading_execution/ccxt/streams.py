"""CCXT Pro private stream translation and supervision.

The stream layer reuses the REST translators so a live update and a snapshot
cannot disagree about a field. Updates are ordered by their own venue timestamp:
an update older than the last one applied for the same identity is dropped, and
an exact duplicate is dropped. A partial snapshot is applied only for the
records it names; it is never read as evidence that an unnamed order, position,
or currency disappeared.

The supervisor owns one task per channel. A failed channel retries with capped
backoff and never stops the other channels. When the first channel fails the
supervisor reports the stream as disconnected; after every channel has delivered
again it runs the supplied recovery hook and reports the stream as connected.
That transition is what asks core to reconcile the REST gap.

Nothing here imports the vendor SDK. The adapter passes bound watch callables
in, which keeps the module importable without the ``ccxt`` extra and testable
with plain fakes.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from unified_trading_execution.ccxt.positions import (
    apply_bitget_position_identity,
    parse_balances,
    parse_position,
)
from unified_trading_execution.ccxt.reconciliation import translate_open_order, translate_trade
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import FillRecord, OrderRecord
from unified_trading_execution.types.position import Balance, Position

logger = logging.getLogger(__name__)

Watch = Callable[[], Awaitable[Any]]
StreamHandler = Callable[[Any], None]
StateHandler = Callable[[bool], None]
RecoveryHandler = Callable[[], Awaitable[None]]
Sleep = Callable[[float], Awaitable[None]]


def order_from_stream(
    entry: Mapping[str, object],
    *,
    instrument: Instrument,
    fallback_time: datetime,
    exchange_id: str | None = None,
) -> OrderRecord | None:
    """Translate one streamed order without diverging from the REST path.

    ``exchange_id`` selects the venue specific client order id rewrite and raw
    status field, so a streamed OKX order joins the same record as a REST read.
    ``None`` means the entry is a protection order this profile cannot
    represent, matching :func:`translate_open_order`.
    """
    return translate_open_order(
        entry,
        instrument=instrument,
        fallback_time=fallback_time,
        exchange_id=exchange_id,
    )


def fill_from_stream(
    entry: Mapping[str, object],
    *,
    instrument: Instrument,
    client_order_id: str,
) -> FillRecord:
    """Translate one streamed trade into a fill."""
    return translate_trade(entry, instrument=instrument, client_order_id=client_order_id)


def position_from_stream(
    entry: Mapping[str, object],
    *,
    instrument: Instrument,
    fallback_time: datetime,
    exchange_id: str | None = None,
) -> Position:
    """Translate one streamed position leg.

    An entry without a venue position id is rejected. A stream update is
    incremental, so merging an id less leg by symbol and side could combine two
    hedged positions; the REST snapshot keeps such a leg as ``position_id=None``
    but a live update must not guess. Bitget UTA is the exception: its payloads
    carry no position id, so the derived lifetime-qualified id from
    :func:`apply_bitget_position_identity` is used instead.
    """
    position = parse_position(entry, instrument=instrument, fallback_time=fallback_time)
    if exchange_id == "bitget":
        position = apply_bitget_position_identity(position, entry)
    if position.position_id is None:
        raise PlatformError("CCXT position stream entry is missing its position id")
    return position


def balances_from_stream(
    entry: Mapping[str, object],
    *,
    updated_at: datetime,
) -> tuple[Balance, ...]:
    """Translate one streamed balance snapshot into the currencies it names.

    Currencies absent from the snapshot are not reported as zero. The mapping is
    applied with :meth:`StreamSupervisor` dedup, so a repeated snapshot is not
    published twice.
    """
    return tuple(parse_balances(entry, updated_at=updated_at).values())


@dataclass(frozen=True, slots=True)
class _Seen:
    updated_at: datetime
    fingerprint: tuple[object, ...]


class StreamDeduplicator:
    """Drop repeated and out of order stream updates per identity.

    Callers pass a monotonically comparable venue timestamp. A record with an
    older timestamp than the last applied one is stale; an equal timestamp with
    an identical fingerprint is a duplicate. A changed snapshot with an equal
    timestamp is accepted because some venues report millisecond collisions.
    """

    def __init__(self) -> None:
        self._orders: dict[str, _Seen] = {}
        self._fills: set[str] = set()
        self._positions: dict[tuple[Instrument, str], _Seen] = {}
        self._balances: dict[str, _Seen] = {}

    def accept_order(self, order: OrderRecord) -> bool:
        key = order.platform_order_id or order.client_order_id
        fingerprint = (
            order.status,
            order.filled_quantity,
            order.average_fill_price,
            order.price,
        )
        return _accept(self._orders, key, order.updated_at, fingerprint)

    def accept_fill(self, fill: FillRecord) -> bool:
        if fill.platform_fill_id in self._fills:
            return False
        self._fills.add(fill.platform_fill_id)
        return True

    def accept_position(self, position: Position) -> bool:
        if position.position_id is None:
            return False
        key = (position.instrument, position.position_id)
        fingerprint = (position.quantity, position.average_entry_price)
        return _accept(self._positions, key, position.updated_at, fingerprint)

    def accept_balance(self, balance: Balance) -> bool:
        fingerprint = (balance.free, balance.used, balance.total)
        return _accept(self._balances, balance.currency, balance.updated_at, fingerprint)


def _accept(
    store: dict[Any, _Seen],
    key: Any,
    updated_at: datetime,
    fingerprint: tuple[object, ...],
) -> bool:
    last = store.get(key)
    if last is not None:
        if updated_at < last.updated_at:
            return False
        if updated_at == last.updated_at and fingerprint == last.fingerprint:
            return False
    store[key] = _Seen(updated_at=updated_at, fingerprint=fingerprint)
    return True


@dataclass(frozen=True, slots=True)
class StreamChannel:
    """One supervised watch loop."""

    name: str
    watch: Watch
    handle: StreamHandler


class StreamSupervisor:
    """Run private stream channels with reconnect and recovery.

    A channel failure is reported once. While any channel is failed the stream
    is not current. When every channel has delivered again, ``on_recovered``
    runs before ``on_state(True)``, so a REST gap repair happens before the
    stream is treated as current again.
    """

    def __init__(
        self,
        channels: Sequence[StreamChannel],
        *,
        on_state: StateHandler,
        on_recovered: RecoveryHandler | None = None,
        sleep: Sleep = asyncio.sleep,
        initial_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
    ) -> None:
        self._channels = tuple(channels)
        self._names = frozenset(channel.name for channel in self._channels)
        self._healthy = set(self._names)
        self._on_state = on_state
        self._on_recovered = on_recovered
        self._sleep = sleep
        self._initial_backoff = initial_backoff_seconds
        self._max_backoff = max_backoff_seconds
        self._tasks: list[asyncio.Task[None]] = []
        self._running = False
        self._failed = False

    @property
    def running(self) -> bool:
        """Whether the supervisor has active channel tasks."""
        return self._running

    @property
    def channels(self) -> tuple[str, ...]:
        """The supervised channel names."""
        return tuple(channel.name for channel in self._channels)

    async def start(self) -> None:
        """Start one task per channel. Calling it again is a no op."""
        if self._running:
            return
        self._running = True
        self._healthy = set(self._names)
        self._failed = False
        self._tasks = [
            asyncio.create_task(self._run(channel), name=f"ccxt-stream-{channel.name}")
            for channel in self._channels
        ]

    async def stop(self) -> None:
        """Cancel every channel task and wait for it to finish."""
        self._running = False
        tasks = self._tasks
        self._tasks = []
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _run(self, channel: StreamChannel) -> None:
        backoff = self._initial_backoff
        while True:
            try:
                payload = await channel.watch()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "CCXT stream %s failed; retrying in %.1fs",
                    channel.name,
                    backoff,
                    exc_info=True,
                )
                self._mark_failed(channel.name)
                await self._sleep(backoff)
                backoff = min(backoff * 2, self._max_backoff)
                continue

            backoff = self._initial_backoff
            await self._mark_healthy(channel.name)
            try:
                channel.handle(payload)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Skipping malformed CCXT stream payload on %s", channel.name)

    def _mark_failed(self, name: str) -> None:
        self._healthy.discard(name)
        if self._failed:
            return
        self._failed = True
        self._on_state(False)

    async def _mark_healthy(self, name: str) -> None:
        self._healthy.add(name)
        if not self._failed or self._healthy != self._names:
            return
        if self._on_recovered is not None:
            try:
                await self._on_recovered()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("CCXT stream recovery reconcile failed")
        self._failed = False
        self._on_state(True)


def mapping_entries(payload: Any) -> tuple[Mapping[str, object], ...]:
    """Return the mapping entries in a watch payload, skipping other values."""
    if isinstance(payload, Mapping):
        return (payload,)
    if isinstance(payload, (list, tuple)):
        return tuple(entry for entry in payload if isinstance(entry, Mapping))
    return ()


def utc_now() -> datetime:
    """Return the current time in UTC for stream translation fallbacks."""
    return datetime.now(tz=UTC)
