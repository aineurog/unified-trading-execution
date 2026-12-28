"""Venue behavior protocol and the unified default.

A reviewed CCXT profile resolves exactly one :class:`VenueBehavior`. The
behavior owns only where a venue diverges; the adapter keeps the generic
mechanics and calls a hook at each divergence point.

The unified default below is the generic path: client order ids are passed
through unchanged, an order is looked up with the plain CCXT order endpoints,
positions come straight from ``fetch_positions``, and protection is
unsupported. A venue module overrides the hooks it needs and inherits the rest.

A behavior is created with its adapter so it can call the generic helpers
directly. The adapter type is imported only for typing, which keeps this module
free of a construction cycle.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from unified_trading_execution.adapter import (
    Adapter,
    PositionProtectionCapability,
)
from unified_trading_execution.ccxt.markets import parse_instrument_spec
from unified_trading_execution.ccxt.orders import (
    CcxtOrderRequest,
    build_order_request,
    entry_client_order_id,
    is_same_client_order_id,
    parse_order_result,
)
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import ParsedProtection
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    MAX_PAGES,
    PAGE_SIZE,
    fetch_pages,
    fill_client_order_id,
    order_id_client_map,
    to_platform_order_snapshot,
    trade_client_order_id,
    trade_order_id,
    translate_open_order,
)
from unified_trading_execution.ccxt.streams import (
    fill_from_stream,
    order_from_stream,
    position_from_stream,
)
from unified_trading_execution.errors import (
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
    UnsupportedOrderTypeError,
)
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.enums import OrderType
from unified_trading_execution.types.instrument import Instrument, InstrumentSpec
from unified_trading_execution.types.market_data import Ticker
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
from unified_trading_execution.types.position import Position

if TYPE_CHECKING:
    from unified_trading_execution.ccxt.adapter import CcxtAdapter


class _Unhandled:
    """Marker for a hook that does not apply to this profile."""

    __slots__ = ()


UNHANDLED = _Unhandled()

CLOSED_LOOKUP_MARGIN_MS = 3_600_000

SUPPORTED_ORDER_TYPES = frozenset(
    {
        OrderType.MARKET,
        OrderType.LIMIT,
        OrderType.STOP,
        OrderType.STOP_LIMIT,
    }
)


@dataclass(frozen=True, slots=True)
class OrderHint:
    """Submission facts that a venue echo does not always repeat."""

    symbol: str
    trigger: bool


def signed_position_quantity(entry: Mapping[str, object]) -> Decimal:
    """Return the position quantity with the sign of its side."""
    from unified_trading_execution.ccxt.numeric import as_decimal

    raw = entry.get("contracts")
    try:
        contracts = as_decimal(raw, field="contracts")
    except ValueError as exc:
        raise PlatformError(f"position has an invalid contracts quantity: {raw!r}") from exc
    if contracts < 0:
        raise PlatformError("position has a negative contracts quantity")
    side = entry.get("side")
    if side is None or side == "":
        return contracts
    if side == "long":
        return contracts
    if side == "short":
        return -contracts
    raise PlatformError(f"position has an unknown side {side!r}")


def require_market_trigger(
    attachment: TpSlAttachment | None,
    field: str,
) -> None:
    """Reject a limit execution price on a protection attachment."""
    if attachment is not None and attachment.limit_price is not None:
        raise ValueError(
            "position protection supports only market execution on trigger; "
            f"{field} must not set limit_price"
        )


class VenueBehavior:
    """The unified default behavior for a reviewed profile.

    Subclasses override only the methods where their venue differs. Every hook
    receives the connected client explicitly where a venue call is needed.
    """

    def __init__(self, adapter: CcxtAdapter) -> None:
        self._adapter = adapter

    # ------------------------------------------------------------------
    # Client order id shape
    # ------------------------------------------------------------------

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        """Return the client order id shape the venue accepts."""
        return client_order_id

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def declared_order_types(self) -> frozenset[OrderType]:
        """Return the order types the connected account can place."""
        return SUPPORTED_ORDER_TYPES

    def validate_order(self, order: UnifiedOrder) -> None:
        """Refuse an order this account type cannot express, before any call."""
        return None

    async def prepare_order(self, order: UnifiedOrder) -> None:
        """Run venue setup that must finish before the order request is built.

        The default does nothing. A venue whose order needs a live reference —
        for example a worst price bound a market order must sign — overrides
        this hook. It runs inside ``place_order`` after validation and before
        the request build, so it may await venue calls.
        """
        return None

    def apply_environment(self, client: Any) -> None:
        """Select a non live environment before any authenticated request."""
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        urls = getattr(client, "urls", None)
        key = "test" if environment is CcxtEnvironment.SANDBOX else "demo"
        if not isinstance(urls, dict) or not urls.get(key):
            raise PlatformConnectionError(
                f"{self._adapter._config.exchange_id!r} does not provide a "
                f"{environment.value} environment"
            )
        if environment is CcxtEnvironment.SANDBOX:
            client.set_sandbox_mode(True)
        else:
            client.enable_demo_trading(True)

    def client_parameters(self, parameters: dict[str, Any]) -> None:
        """Reshape the kwargs passed to the ccxt exchange factory.

        The default forwards ``apiKey``/``secret`` untouched. A venue whose
        credentials are not an API key pair — for example an Ethereum
        keypair — overrides this hook to rename or derive them.
        """
        return None

    def prepare_markets(self, client: Any) -> None:
        """Normalize venue market entries after ``load_markets``.

        The default does nothing. A venue whose unified market rows carry a
        field the shared market rules reject for its product — for example a
        perpetual sentinel ``expiry`` — overrides this hook to rewrite the
        entries in place before any resolution runs.
        """
        return None

    async def prepare_streams(self, client: Any) -> None:
        """Run venue setup that must finish before stream channels subscribe.

        The default does nothing. A venue whose private watch calls need
        session state the watch itself cannot fetch — for example an account id
        only visible in an authenticated REST payload — overrides this hook.
        It runs after ``load_markets`` and only when the profile certifies
        streams; a failure here must not fail the REST connection.
        """
        return None

    def supports_balance_stream(self) -> bool:
        """Whether the private balance channel can feed the unified model.

        The default is True. A venue whose balance channel is scoped to one
        subaccount or carries totals without the margin in use overrides this
        to False; the channel is then not subscribed and REST
        ``fetch_balances`` stays authoritative.
        """
        return True

    def supports_position_stream(self) -> bool:
        """Whether the private position channel can feed the unified model.

        The default is True. A venue with no position channel — or whose
        pushes cannot derive a stable position identity — overrides this to
        False; the channel is then not subscribed and REST
        ``fetch_positions`` stays authoritative.
        """
        return True

    def supports_fill_stream(self) -> bool:
        """Whether the venue exposes a private trade channel for fills.

        The default is True. A venue with no ``watch_my_trades`` equivalent —
        whose fills only exist inside order lifecycle events or the REST
        fills ledger — overrides this to False; the fills channel is then
        not required and not subscribed, and REST ``fetch_fills`` plus order
        stream events stay authoritative.
        """
        return True

    def order_stream_watches(
        self, client: Any
    ) -> tuple[tuple[str, Callable[[], Awaitable[Any]]], ...]:
        """Return extra private order channels beyond the default orders watch.

        Each entry is a ``(channel name, watch callable)`` pair handled by the
        shared order payload translator. A venue whose trigger or algo orders
        publish on a separate channel — for example BloFin ``orders-algo`` —
        overrides this so those lifecycle events reach the same order mirror.
        """
        return ()

    def position_protection_capability(
        self, instrument: Instrument
    ) -> PositionProtectionCapability:
        """Report the unified default: no position protection."""
        return Adapter.position_protection_capability(self._adapter, instrument)

    # ------------------------------------------------------------------
    # Market metadata
    # ------------------------------------------------------------------

    async def instrument_spec(
        self,
        client: Any,
        market: Mapping[str, object],
        *,
        precision_mode: object,
        market_type: CcxtMarketType,
    ) -> InstrumentSpec:
        """Map one market's precision and limits to an :class:`InstrumentSpec`.

        The default delegates to the shared CCXT market rules. A venue whose
        precision mode has no fixed step — for example significant digit
        precision, where the step depends on the price magnitude — overrides
        this hook and may await venue calls such as a ticker fetch.
        """
        return parse_instrument_spec(
            market,
            precision_mode=precision_mode,
            market_type=market_type,
        )

    # ------------------------------------------------------------------
    # Translation
    # ------------------------------------------------------------------

    @property
    def _exchange_id(self) -> str:
        return self._adapter._config.profile_key.exchange_id

    def build_order_request(
        self,
        order: UnifiedOrder,
        *,
        symbol: str,
        amount: str,
        price: str | None,
        stop_price: str | None,
    ) -> CcxtOrderRequest:
        """Translate a validated order into the venue request shape."""
        profile = self._adapter._config.profile_key
        return build_order_request(
            order,
            exchange_id=profile.exchange_id,
            market_type=profile.market_type,
            subtype=profile.subtype,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
        )

    def parse_order_result(
        self,
        entry: Mapping[str, object],
        *,
        client_order_id: str,
        fallback_time: datetime,
    ) -> OrderResult:
        """Build an order result from one venue order mapping."""
        return parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=fallback_time,
            exchange_id=self._exchange_id,
        )

    def translate_open_entry(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one REST open order, or skip one this profile cannot represent."""
        return translate_open_order(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id=self._exchange_id,
        )

    def translate_stream_order(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one streamed order with the REST translator."""
        return order_from_stream(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id=self._exchange_id,
        )

    def translate_stream_position(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> Position:
        """Translate one streamed position leg."""
        return position_from_stream(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id=self._exchange_id,
        )

    def translate_stream_fill(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        client_order_id: str,
    ) -> FillRecord:
        """Translate one streamed trade into a fill."""
        return fill_from_stream(entry, instrument=instrument, client_order_id=client_order_id)

    def resolve_fill_client_order_id(
        self,
        trade: Mapping[str, object],
        id_map: Mapping[str, str],
    ) -> str:
        """Resolve the client order id a fill is filed under."""
        return fill_client_order_id(trade, id_map, exchange_id=self._exchange_id)

    def note_stream_order(self, entry: Mapping[str, object]) -> None:
        """Observe one mapped stream order entry; the default ignores it."""

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def modify_order(self, modification: OrderModification) -> OrderResult:
        """Amend a resting order; only a profile that certifies it overrides."""
        exchange_id = self._adapter._config.profile_key.exchange_id
        raise UnsupportedOrderTypeError(f"CCXT {exchange_id!r} order modification is not certified")

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        """Cancel one order by client id through the generic order endpoints."""
        adapter = self._adapter
        venue_id = self.to_venue_client_order_id(client_order_id)
        await adapter._call(
            "cancel_order",
            lambda: client.cancel_order(venue_id, None, {"clientOrderId": venue_id}),
        )
        adapter._order_refs.pop(client_order_id, None)
        result = await adapter.get_order_by_client_id(client_order_id)
        if result is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        return result

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        """Return one order by client order id, or ``None``."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = self.to_venue_client_order_id(client_order_id)
        entry = await adapter._find_entry(client, client_order_id, venue_id)
        if entry is None:
            return None
        return self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through the generic order lookups."""
        adapter = self._adapter
        client = adapter._require_client()
        exchange_id = adapter._config.profile_key.exchange_id
        venue_id = self.to_venue_client_order_id(context.client_order_id)
        platform_id = context.platform_order_id or adapter._order_refs.get(context.client_order_id)
        if platform_id is not None:
            entry = await adapter._fetch_entry_by_id(client, platform_id)
            if entry is not None:
                if not self._echo_matches(entry, venue_id, exchange_id):
                    return OrderResolution(
                        kind=OrderResolutionKind.INDETERMINATE,
                        detail=f"{exchange_id} order id resolved to a different client order id",
                    )
                return adapter._resolution_for(entry, context.client_order_id)
        open_entry = await adapter._fetch_open_entry(client, venue_id)
        if open_entry is not None:
            return adapter._resolution_for(open_entry, context.client_order_id)
        closed_entry = await adapter._fetch_closed_entry(
            client, venue_id, since=context.submitted_at
        )
        if closed_entry is not None:
            return adapter._resolution_for(closed_entry, context.client_order_id)
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="Open and closed lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a venue snapshot for one outstanding submission, if any."""
        adapter = self._adapter
        client = adapter._require_client()
        exchange_id = adapter._config.profile_key.exchange_id
        venue_id = self.to_venue_client_order_id(context.client_order_id)
        platform_id = context.platform_order_id or adapter._order_refs.get(context.client_order_id)

        entry: Mapping[str, object] | None = None
        if platform_id is not None:
            entry = await adapter._fetch_entry_by_id(client, platform_id)
        if entry is None:
            entry = await adapter._fetch_open_entry(client, venue_id)
        if entry is None:
            entry = await adapter._fetch_closed_entry(client, venue_id, since=context.submitted_at)
        if entry is None:
            return None
        if not self._echo_matches(entry, venue_id, exchange_id):
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id=exchange_id
        )

    @staticmethod
    def _echo_matches(entry: Mapping[str, object], venue_id: str, exchange_id: str) -> bool:
        echoed = entry_client_order_id(entry, exchange_id=exchange_id)
        if echoed is None:
            return True
        return is_same_client_order_id(echoed, venue_id, exchange_id=exchange_id)

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_position_entries(self, client: Any) -> object:
        """Return raw position entries, or ``UNHANDLED`` for the generic read."""
        return UNHANDLED

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Adjust a parsed leg identity when the venue payload requires it."""
        return position

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return raw open order entries through the generic order endpoints."""
        return await fetch_pages(
            lambda offset: self._adapter._call(
                "fetch_open_orders",
                lambda: client.fetch_open_orders(None, None, None, {"ofs": offset}),
            ),
            page_size=PAGE_SIZE,
            max_pages=MAX_PAGES,
            label="fetch_open_orders",
        )

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch recent trades and group them by the client order id they join to."""
        adapter = self._adapter
        client = adapter._require_client()
        if since is not None and since.tzinfo is None:
            raise ValueError("since must be timezone-aware (UTC)")
        exchange_id = adapter._config.profile_key.exchange_id
        since_ms = (
            None
            if since is None
            else max(0, int(since.timestamp() * 1000) - FILL_LOOKBACK_MARGIN_MS)
        )
        trades = await fetch_pages(
            lambda offset: adapter._call(
                "fetch_my_trades",
                lambda: client.fetch_my_trades(None, since_ms, None, {"ofs": offset}),
            ),
            page_size=PAGE_SIZE,
            max_pages=MAX_PAGES,
            label="fetch_my_trades",
        )
        if not trades:
            return {}
        id_map = {platform_id: client_id for client_id, platform_id in adapter._order_refs.items()}
        open_entries = await self.fetch_open_entries(client)
        id_map.update(order_id_client_map(open_entries, exchange_id=exchange_id))
        unresolved = any(
            trade_client_order_id(trade, exchange_id=exchange_id) is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved:
            closed_entries = await fetch_pages(
                lambda offset: adapter._call(
                    "fetch_closed_orders",
                    lambda: client.fetch_closed_orders(None, since_ms, None, {"ofs": offset}),
                ),
                page_size=PAGE_SIZE,
                max_pages=MAX_PAGES,
                label="fetch_closed_orders",
            )
            id_map.update(order_id_client_map(closed_entries, exchange_id=exchange_id))
        return adapter._translate_fills(client, trades, id_map)

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry is a trigger or algo order, not a plain order."""
        return False

    def normalize_balance_entry(self, entry: Mapping[str, object]) -> Mapping[str, object]:
        """Return a balance entry with venue specific residuals normalized."""
        return entry

    def normalize_balance_response(self, response: Mapping[str, object]) -> Mapping[str, object]:
        """Return a REST ``fetch_balance`` response with venue residuals normalized."""
        return response

    # ------------------------------------------------------------------
    # Position protection
    # ------------------------------------------------------------------

    async def modify_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: TpSlAttachment | None = None,
        stop_loss: TpSlAttachment | None = None,
        trigger_basis: TrailingBasis | None = None,
    ) -> None:
        raise NotImplementedError(
            f"{self._adapter.platform_name} does not support modifying TP/SL on open positions"
        )

    async def get_position_tpsl(
        self, instrument: Instrument, position_id: str
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        raise NotImplementedError(
            f"{self._adapter.platform_name} does not support reading TP/SL on open positions"
        )

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        raise NotImplementedError(
            f"{self._adapter.platform_name} does not support clearing TP/SL on open positions"
        )

    # Shared protection helpers used by more than one venue.

    def read_protection(
        self,
        entries: list[Mapping[str, object]],
        parse: Callable[[Mapping[str, object]], ParsedProtection],
    ) -> ParsedProtection:
        """Merge owned protective orders into one parsed view.

        Each side may be claimed by at most one order; duplicates mean the
        owned set does not describe one position and are reported.
        """
        take_profit: TpSlAttachment | None = None
        stop_loss: TpSlAttachment | None = None
        take_profit_basis: TrailingBasis | None = None
        stop_loss_basis: TrailingBasis | None = None
        for entry in entries:
            parsed = parse(entry)
            if parsed.take_profit is not None:
                if take_profit is not None:
                    raise PlatformError(
                        "venue reports more than one owned take profit for one position"
                    )
                take_profit = parsed.take_profit
                take_profit_basis = parsed.take_profit_basis
            if parsed.stop_loss is not None:
                if stop_loss is not None:
                    raise PlatformError(
                        "venue reports more than one owned stop loss for one position"
                    )
                stop_loss = parsed.stop_loss
                stop_loss_basis = parsed.stop_loss_basis
        return ParsedProtection(
            take_profit=take_profit,
            stop_loss=stop_loss,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )

    def merged_protection_price(
        self,
        client: Any,
        symbol: str,
        requested: TpSlAttachment | None,
        current: TpSlAttachment | None,
    ) -> str | None:
        """Format a requested side, or keep the current side's price."""
        if requested is not None:
            return self._adapter._format_price(client, symbol, requested.trigger_price)
        return self.protection_price(client, symbol, current)

    def protection_price(
        self,
        client: Any,
        symbol: str,
        attachment: TpSlAttachment | None,
    ) -> str | None:
        if attachment is None:
            return None
        return self._adapter._format_price(client, symbol, attachment.trigger_price)

    @staticmethod
    def market_reference(ticker: Ticker, basis: TrailingBasis | None) -> Decimal | None:
        """Return the market price a trigger of *basis* is validated against."""
        if basis is TrailingBasis.MARK and ticker.mark is not None:
            return ticker.mark
        if ticker.last is not None:
            return ticker.last
        return ticker.mark

    async def validate_protection_prices(
        self,
        instrument: Instrument,
        quantity: Decimal,
        *,
        take_profit: TpSlAttachment | None,
        stop_loss: TpSlAttachment | None,
        take_profit_basis: TrailingBasis | None,
        stop_loss_basis: TrailingBasis | None,
    ) -> None:
        """Reject a trigger the venue would refuse before canceling current ones."""
        if take_profit is None and stop_loss is None:
            return
        ticker = await self._adapter.fetch_ticker(instrument)
        if ticker is None:
            return
        long = quantity > 0
        if stop_loss is not None:
            reference = self.market_reference(ticker, stop_loss_basis)
            if reference is not None:
                price = stop_loss.trigger_price
                if long and not price < reference:
                    raise _side_error("stop loss", price, reference, "below", "long")
                if not long and not price > reference:
                    raise _side_error("stop loss", price, reference, "above", "short")
        if take_profit is not None:
            reference = self.market_reference(ticker, take_profit_basis)
            if reference is not None:
                price = take_profit.trigger_price
                if long and not price > reference:
                    raise _side_error("take profit", price, reference, "above", "long")
                if not long and not price < reference:
                    raise _side_error("take profit", price, reference, "below", "short")


def _side_error(
    field: str,
    price: Decimal,
    reference: Decimal,
    direction: str,
    side: str,
) -> Exception:
    from unified_trading_execution.errors import InvalidOrderError

    return InvalidOrderError(
        f"{field} {price} must be {direction} the market price {reference} for a {side} position"
    )
