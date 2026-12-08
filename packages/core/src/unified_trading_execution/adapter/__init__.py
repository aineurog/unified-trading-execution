"""Adapter ABC — the complete contract every platform adapter must implement.

No adapter method contains business logic, retry policy, or risk decisions.
Every method that can fail translates platform-native errors into the
common exception hierarchy before the error crosses the adapter boundary.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from unified_trading_execution.events import EventBus
from unified_trading_execution.state.halt import HaltStateMachine
from unified_trading_execution.trailing.types import (
    CandleTimeframe,
    NativeTrailingRequest,
    NativeTrailingResult,
    TrailingActivation,
    TrailingBasis,
    TrailingOffsetType,
)
from unified_trading_execution.types.enums import OrderType
from unified_trading_execution.types.instrument import Instrument, InstrumentSpec
from unified_trading_execution.types.market_data import Candle, Ticker
from unified_trading_execution.types.order import (
    FillRecord,
    OrderModification,
    OrderRecord,
    OrderRecoveryContext,
    OrderResolution,
    OrderResolutionKind,
    OrderResult,
    PlatformOrderSnapshot,
    TpSlAttachment,
    UnifiedOrder,
)
from unified_trading_execution.types.position import Balance, Position

if TYPE_CHECKING:
    from unified_trading_execution.state import StateStore


__all__ = [
    "Adapter",
    "Balance",
    "Candle",
    "CandleTimeframe",
    "FillRecord",
    "Instrument",
    "InstrumentSpec",
    "MarketDataCapability",
    "NativeTrailingRequest",
    "NativeTrailingResult",
    "OrderModification",
    "OrderRecord",
    "OrderRecoveryContext",
    "OrderResolution",
    "OrderResult",
    "OrderType",
    "Position",
    "PositionProtectionCapability",
    "RateLimits",
    "Ticker",
    "TpSlAttachment",
    "TrailingActivation",
    "TrailingBasis",
    "TrailingCapability",
    "TrailingOffsetType",
    "UnifiedOrder",
]


@dataclass(frozen=True, slots=True)
class RateLimits:
    """Platform's current rate-limit state — queried by the self-throttling validator."""

    requests_per_interval: int
    interval_seconds: float
    remaining: int
    reset_at: datetime


@dataclass(frozen=True, slots=True)
class PositionProtectionCapability:
    """What an adapter can do with static TP/SL on one position leg."""

    supported: bool
    can_set_stop: bool
    can_set_take_profit: bool
    can_clear_stop: bool
    can_clear_take_profit: bool
    preserves_unmentioned_side: bool
    trigger_bases: frozenset[TrailingBasis]
    min_reprice_interval_seconds: float
    reprice_gap: bool


@dataclass(frozen=True, slots=True)
class TrailingCapability:
    """What an adapter can express as a native venue trailing stop."""

    supported: bool
    offset_types: frozenset[TrailingOffsetType]
    bases: frozenset[TrailingBasis]
    activations: frozenset[TrailingActivation]
    supports_step: bool
    supports_initial_stop: bool
    supports_take_profit: bool
    position_scoped: bool
    min_reprice_interval_seconds: float


@dataclass(frozen=True, slots=True)
class MarketDataCapability:
    """What ticker and candle data an adapter can serve for one instrument."""

    ticker_bases: frozenset[TrailingBasis]
    min_ticker_interval_seconds: float
    candle_timeframes: frozenset[CandleTimeframe]
    streaming_ticker: bool


class Adapter(ABC):
    """Abstract base class for every platform adapter.

    Each adapter is constructed with its own configuration (credentials,
    testnet/live switch, etc.) and a reference to the EventBus. The adapter
    publishes translated events to this bus from its internal websocket handlers.

    The adapter does not hold a reference to the state mirror — it produces
    events that core's state mirror consumes.  ``attach_state_store`` is the one
    documented exception, scoped to adapter-owned intent persistence (e.g.
    leverage/margin-mode), never the mirror itself.
    """

    # ---- Identification ----

    @property
    @abstractmethod
    def platform_name(self) -> str:
        """Human-readable platform identifier (e.g. 'bybit', 'ctrader')."""
        ...

    @property
    @abstractmethod
    def account_id(self) -> str:
        """Unique account identifier on this platform."""
        ...

    async def resolve_account_id(self) -> str:
        """Return the canonical platform account identity.

        Defaults to :attr:`account_id`.  Adapters whose configured account
        label is not itself a unique platform identity override this to resolve
        the real identifier from the platform — e.g. Bybit returns its account
        ``uid`` from ``GET /v5/account/info``.  The engine calls this on connect
        to key the auto-derived state-store path, so two accounts of the same
        platform never collide on one file.  Implementations should degrade to
        ``self.account_id`` rather than raise when resolution is unavailable.
        """
        return self.account_id

    # ---- Connection lifecycle ----

    @abstractmethod
    async def connect(self) -> None:
        """Open persistent connections (REST session + WebSocket streams).

        Must publish ConnectionStateEvent(connected=True) on successful connect.
        """
        ...

    @abstractmethod
    async def disconnect(self) -> None:
        """Close all connections gracefully.

        Must publish ConnectionStateEvent(connected=False) on disconnect.
        """
        ...

    @property
    @abstractmethod
    def is_connected(self) -> bool:
        """Return True if connections are currently established."""
        ...

    # ---- Order operations ----

    @abstractmethod
    async def place_order(self, order: UnifiedOrder) -> OrderResult:
        """Translate and submit a fully-validated order to the platform.

        Receives a UnifiedOrder that has already passed all risk checks.
        If the platform supports native TP/SL attachment, the adapter uses it.
        If not supported, raises UnsupportedOrderTypeError — never approximates.
        """
        ...

    @abstractmethod
    async def modify_order(self, modification: OrderModification) -> OrderResult:
        """Translate and submit an order modification to the platform.

        Core runs risk checks against the resulting order before calling this.
        Unsupported modification fields raise UnsupportedOrderTypeError.
        """
        ...

    @abstractmethod
    async def cancel_order(self, client_order_id: str) -> OrderResult:
        """Cancel an existing order by client_order_id.

        Raises OrderNotFoundError if the platform does not know the order.
        """
        ...

    @abstractmethod
    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        """Query order status by client_order_id. Returns None if not found."""
        ...

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve one outstanding submission using core provided context.

        Optional — the default preserves the legacy behaviour: it queries
        :meth:`get_order_by_client_id`, reports a result as found, and treats
        ``None`` as indeterminate.  Returning indeterminate from this default
        is deliberate: the legacy contract's ``None`` does not certify that the
        lookup was complete, and core must never mistake incomplete evidence
        for authoritative absence.

        Adapters whose venue supports a complete client order ID lookup should
        override this and return ``ABSENT`` only when the venue confirms the
        order does not exist.  The adapter must not read StateStore; everything
        needed is in *context*.
        """
        existing = await self.get_order_by_client_id(context.client_order_id)
        if existing is None:
            return OrderResolution(
                kind=OrderResolutionKind.INDETERMINATE,
                detail="legacy client order ID lookup returned no order",
            )
        return OrderResolution(kind=OrderResolutionKind.FOUND, result=existing)

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a venue order snapshot for one outstanding submission.

        Optional — returns ``None`` by default.  Core calls this as a second
        lookup when :meth:`recover_order` returns ``INDETERMINATE``.  A ``None``
        return means "no additional evidence", never "order absent".
        """
        return None

    async def cancel_order_with_context(self, context: OrderRecoveryContext) -> OrderResult:
        """Cancel a recovered order using context when a client ID is not enough.

        Optional — defaults to :meth:`cancel_order` with the intent's client
        order ID.  Adapters whose cancel path needs the venue order ID or
        namespace carried on the context override this.
        """
        return await self.cancel_order(context.client_order_id)

    # ---- Instrument metadata ----

    @abstractmethod
    async def fetch_instrument_spec(self, instrument: Instrument) -> InstrumentSpec:
        """Fetch trading rules for a single instrument from the platform.

        Raises InvalidSymbolError if the instrument is not tradable.
        """
        ...

    # ---- Capability reporting ----

    @abstractmethod
    def supported_order_types(self) -> frozenset[OrderType]:
        """Return the set of order types this adapter supports.

        Must always include at minimum: {MARKET, LIMIT, STOP, STOP_LIMIT}.
        Core validates every order against this set before calling place_order.
        """
        ...

    def position_protection_capability(
        self, instrument: Instrument
    ) -> PositionProtectionCapability:
        """Return what this adapter can do with static TP/SL on a position leg.

        The default is fully unsupported.  Synthetic trailing requires
        ``supported`` and ``preserves_unmentioned_side``; the manager also
        needs ``get_position_tpsl`` to read protection back.
        """
        return PositionProtectionCapability(
            supported=False,
            can_set_stop=False,
            can_set_take_profit=False,
            can_clear_stop=False,
            can_clear_take_profit=False,
            preserves_unmentioned_side=False,
            trigger_bases=frozenset(),
            min_reprice_interval_seconds=0.0,
            reprice_gap=False,
        )

    def trailing_capability(self, instrument: Instrument) -> TrailingCapability:
        """Return the native trailing features this adapter can honour.

        The default is fully unsupported.  Declare venue terms only; a
        ``PROFIT_PERCENT`` activation is resolved to a price before the call.
        """
        return TrailingCapability(
            supported=False,
            offset_types=frozenset(),
            bases=frozenset(),
            activations=frozenset(),
            supports_step=False,
            supports_initial_stop=False,
            supports_take_profit=False,
            position_scoped=False,
            min_reprice_interval_seconds=0.0,
        )

    def market_data_capability(self, instrument: Instrument) -> MarketDataCapability:
        """Return the ticker and candle data this adapter can serve.

        The default advertises no data.  ``ticker_bases`` describes what
        ``fetch_ticker`` actually populates, not what the venue publishes.
        """
        return MarketDataCapability(
            ticker_bases=frozenset(),
            min_ticker_interval_seconds=0.0,
            candle_timeframes=frozenset(),
            streaming_ticker=False,
        )

    # ---- Rate limits ----

    @abstractmethod
    async def get_rate_limits(self) -> RateLimits:
        """Return the platform's current rate-limit state.

        Queried by the self-throttling validator. Core may cache this briefly
        (TTL determined by interval_seconds) rather than calling on every dispatch.
        """
        ...

    # ---- Market data (optional) ----

    async def fetch_ticker(self, instrument: Instrument) -> Ticker | None:
        """Fetch the latest price snapshot for a single *instrument*.

        Optional — raises ``NotImplementedError`` by default.  Returns a
        :class:`Ticker` whose populated fields reflect what the platform
        provides for the instrument's category: ``bid``/``ask``/``last`` where
        available, and ``mark`` only for derivatives (never for spot/forex).
        Returns ``None`` when the symbol is known but has no live quote (market
        closed, halted, or no data subscription) — distinct from a bad symbol,
        which must raise ``InvalidSymbolError``, and from an unsupported
        platform, which keeps the ``NotImplementedError`` default.

        This is a fresh snapshot, not a cache.  The trailing worker may poll it
        at the minimum interval declared by ``market_data_capability``; other
        callers should take one snapshot and not poll.  It is intentionally not
        wired into the engine's reference-price sanity check - that remains the
        caller-supplied ``get_reference_price`` callback.
        """
        raise NotImplementedError(
            f"{self.platform_name} does not support fetching a current price snapshot"
        )

    async def fetch_candles(
        self,
        instrument: Instrument,
        timeframe: CandleTimeframe,
        *,
        limit: int,
    ) -> list[Candle]:
        """Fetch closed OHLC candles for ATR, oldest first and most recent last.

        Optional — raises ``NotImplementedError`` by default.  Never include the
        candle that is still forming, and never return an empty list to hide a
        transport failure.  A symbol the venue does not provide raises
        ``InvalidSymbolError``.  ``limit`` is a maximum; returning fewer closed
        candles is allowed.
        """
        raise NotImplementedError(f"{self.platform_name} does not support fetching candles for ATR")

    # ---- Position TP/SL modification (optional) ----

    async def modify_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: TpSlAttachment | None = None,
        stop_loss: TpSlAttachment | None = None,
        trigger_basis: TrailingBasis | None = None,
    ) -> None:
        """Modify TP/SL on an existing open position.

        Optional — raises ``NotImplementedError`` by default.  Platforms that
        support modifying TP/SL on positions (MT5 via ``TRADE_ACTION_SLTP``,
        IBKR via OCA orders, Bybit via ``set_trading_stop``) override this
        method.  At least one of *take_profit* or *stop_loss* must be provided.

        Every side the caller does not mention is preserved.  An implementation
        that cannot guarantee that must not report
        ``PositionProtectionCapability.preserves_unmentioned_side``.

        *trigger_basis* is the price feed the venue should watch to fire the
        stop, resolved by the caller.  ``None`` means "use the venue default",
        preserving the behavior of adapters and callers that predate this
        keyword.  An adapter must only honor a basis it declares in
        ``PositionProtectionCapability.trigger_bases`` and must never map one
        it cannot express; ignore the keyword when the venue cannot set it.

        *position_id* is the platform-assigned position identifier (MT5 ticket,
        Bybit ``positionIdx``, IBKR ``conId``, ...).  It is scoped by
        *instrument* because some platforms reuse the same ``position_id``
        across instruments (e.g. Bybit's ``positionIdx`` is ``0`` for every
        one-way symbol).  Adapters whose ``position_id`` is globally unique may
        ignore *instrument*.  It is **not** the same as
        ``UnifiedOrder.position_id`` (a client-side passthrough); it is the
        platform's own position reference obtained from ``PositionUpdateEvent``
        or the state store.
        """
        raise NotImplementedError(
            f"{self.platform_name} does not support modifying TP/SL on open positions"
        )

    async def get_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read the current TP/SL on an existing open position.

        Optional — raises ``NotImplementedError`` by default.  Returns
        ``(take_profit, stop_loss)`` where each element is ``None`` when that
        side has no stop set, or ``None`` when there is no open position at
        *position_id*.  ``position_id`` and *instrument* follow the same
        conventions as :meth:`modify_position_tpsl`.
        """
        raise NotImplementedError(
            f"{self.platform_name} does not support reading TP/SL on open positions"
        )

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on an open position leg.

        Optional — raises ``NotImplementedError`` by default.  At least one of
        *take_profit* or *stop_loss* must be true.  Clear only the named sides
        and preserve the others.  When the venue attaches protection to the
        position and the position is confirmed flat, return quietly; venues
        with separate protective orders must still cancel owned orders.
        """
        if not take_profit and not stop_loss:
            raise ValueError("at least one of take_profit or stop_loss must be true")
        raise NotImplementedError(
            f"{self.platform_name} does not support clearing TP/SL on open positions"
        )

    # ---- Native trailing (optional) ----

    async def place_trailing_stop(self, request: NativeTrailingRequest) -> NativeTrailingResult:
        """Place or replace a native trailing stop for one position leg.

        Optional — raises ``NotImplementedError`` by default.  Must not clear
        or alter the current take profit or stop loss.
        """
        raise NotImplementedError(f"{self.platform_name} does not support native trailing stops")

    async def cancel_trailing_stop(self, native_id: str, instrument: Instrument) -> None:
        """Cancel a native trailing stop by venue identifier.

        Optional — raises ``NotImplementedError`` by default.
        """
        raise NotImplementedError(f"{self.platform_name} does not support native trailing stops")

    async def get_trailing_stop(
        self, native_id: str, instrument: Instrument
    ) -> NativeTrailingResult | None:
        """Read a native trailing stop by venue identifier.

        Optional — raises ``NotImplementedError`` by default.  Returns ``None``
        only when the venue confirms the trail is absent.

        This is the post-placement read: it needs a ``native_id`` returned by
        :meth:`place_trailing_stop` or loaded from persisted state.  Use
        :meth:`get_position_trailing_stop` to detect a trail before attaching.
        """
        raise NotImplementedError(f"{self.platform_name} does not support native trailing stops")

    async def get_position_trailing_stop(
        self, instrument: Instrument, position_id: str
    ) -> NativeTrailingResult | None:
        """Read the native trailing stop attached to one position leg.

        Optional — raises ``NotImplementedError`` by default.  Unlike
        :meth:`get_trailing_stop`, this is keyed by the position leg, not by a
        venue ``native_id``, so it can be called before ``place_trailing_stop``
        to detect a pre-existing trail and apply the takeover rule.

        Return ``None`` only when the venue confirms the leg has no native
        trail.  Raise on transport errors.  ``position_id`` follows the same
        conventions as :meth:`modify_position_tpsl`.  Adapters that declare
        native trailing support must implement this before native attach can
        run.
        """
        raise NotImplementedError(
            f"{self.platform_name} does not support reading a native trailing stop by position"
        )

    # ---- Reconciliation data (optional — not required for basic operation) ----

    async def fetch_positions(self) -> list[Position]:
        """Fetch all open positions from the platform as a list of legs.

        One ``Position`` per terminal position leg: a hedged account yields
        multiple entries for the same instrument (each with its own
        ``position_id``), and a netted account yields a single entry.

        Optional: raises NotImplementedError by default. Adapters that
        implement this method enable full reconciliation.
        """
        raise NotImplementedError(f"{self.platform_name} does not support bulk position fetch")

    async def fetch_balances(self) -> dict[str, Balance]:
        """Fetch all account balances from the platform, keyed by currency.

        Optional: raises NotImplementedError by default.
        """
        raise NotImplementedError(f"{self.platform_name} does not support bulk balance fetch")

    async def fetch_open_orders(self) -> dict[str, OrderRecord]:
        """Fetch all open orders from the platform, keyed by client_order_id.

        Optional: raises NotImplementedError by default.
        """
        raise NotImplementedError(f"{self.platform_name} does not support bulk order fetch")

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[FillRecord]]:
        """Fetch recent fills from the platform, keyed by client_order_id.

        Optional: raises NotImplementedError by default.

        *since* is an optional lower bound (UTC) for the fill window, used by
        reconciliation to fetch only fills newer than the persisted "clean
        through" watermark.  When omitted, the adapter returns its own recent
        window.  Adapters that ignore *since* should still accept the keyword
        so core can call them uniformly.
        """
        raise NotImplementedError(f"{self.platform_name} does not support bulk fill fetch")

    # ---- Adapter-owned user intent (optional) ------------------------

    def attach_halt_machine(self, halt_machine: HaltStateMachine | None) -> None:
        """Optional: let core share its halt state machine with the adapter.

        Adapters that enforce adapter-owned user intent (e.g. Bybit leverage
        drift) override this to store the reference so they can enter
        instrument-scoped halts directly. Default no-op.
        """
        return None

    def attach_event_bus(self, event_bus: EventBus) -> None:
        """Let core share its EventBus with the adapter.

        The engine owns the single EventBus and hands it to the adapter via
        this hook so the adapter can publish translated events (fills,
        position/balance updates) without ever constructing a bus itself.
        Default no-op — adapters that publish events override this to store
        the reference.
        """
        return None

    def attach_state_store(self, state_store: StateStore) -> None:
        """Optional: provide the shared StateStore to the adapter.

        Adapters that persist adapter-owned intent (leverage/margin-mode)
        may use this hook to store a reference to the engine-managed StateStore.
        Default no-op so adapters that do not need the store are unaffected.
        """
        return None

    async def reconcile_user_intent(self) -> None:
        """Optional: reconcile adapter-owned user intent with the platform.

        Adapters that manage user intent (e.g. Bybit leverage / margin mode,
        Section 5.3) override this. Core calls it during a reconciliation pass
        so adapter-owned drift is corrected (reapplied / notified / halted)
        without core knowing adapter-specific types. Default no-op.
        """
        return None
