"""Gate.io linear swap behavior.

Gate splits orders into two namespaces: regular orders and ``price_orders``
trigger orders, which CCXT selects through ``params={"trigger": True}`` on
every read, cancel, and list call. Trigger creation goes through the
``triggerPrice`` alias — the ``trigger=True`` flag is a boolean the venue
rejects. Position protection is two owned reduce only price orders per
position (a stop leg and a take profit leg) carrying deterministic
``t-ute<hash>`` client ids. Positions report no unified id, so the leg
identity is derived from contract, side, and the venue open time; stream
payloads carry no open time, so streamed legs resolve to no id and are
dropped rather than guessed. Private watch calls additionally need the
account ``uid``, resolved once over REST before channels subscribe.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from unified_trading_execution.adapter import (
    Adapter,
    PositionProtectionCapability,
)
from unified_trading_execution.ccxt.orders import (
    entry_client_order_id,
    is_same_client_order_id,
    to_gate_client_order_id,
)
from unified_trading_execution.ccxt.positions import (
    apply_gate_position_identity,
    gate_position_leg_id,
    parse_position,
)
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    gate_is_protection_text,
    gate_protection_client_order_ids,
    gate_protection_text,
    gate_trigger_price_type,
    is_gate_protection_entry,
    parse_gate_protection_entry,
)
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    MAX_PAGES,
    PAGE_SIZE,
    fetch_pages,
    order_id_client_map,
    to_platform_order_snapshot,
    trade_client_order_id,
    trade_order_id,
    translate_open_order,
)
from unified_trading_execution.ccxt.streams import order_from_stream
from unified_trading_execution.ccxt.venues.base import (
    OrderHint,
    VenueBehavior,
    signed_position_quantity,
)
from unified_trading_execution.errors import (
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
)
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.enums import (
    AssetClass,
    OrderType,
    TimeInForce,
)
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    OrderRecord,
    OrderRecoveryContext,
    OrderResolution,
    OrderResolutionKind,
    OrderResult,
    PlatformOrderSnapshot,
    TpSlAttachment,
)
from unified_trading_execution.types.position import Position

if TYPE_CHECKING:
    from unified_trading_execution.ccxt.adapter import CcxtAdapter

logger = logging.getLogger(__name__)

_CLOSED_LOOKUP_MARGIN_MS = 3_600_000


class GateLinearSwapBehavior(VenueBehavior):
    """Gate.io USDT-M perpetual swaps."""

    def __init__(self, adapter: CcxtAdapter) -> None:
        super().__init__(adapter)

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        return to_gate_client_order_id(client_order_id)

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def apply_environment(self, client: Any) -> None:
        """Select Gate testnet through sandbox mode for non live profiles.

        Gate's only non live endpoint set is the testnet, reached with
        ``set_sandbox_mode``; there is no separate demo-trading flag.
        """
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment not in (CcxtEnvironment.DEMO, CcxtEnvironment.SANDBOX):
            raise PlatformConnectionError(
                f"Gate provides only a testnet environment, not {environment.value}"
            )
        client.set_sandbox_mode(True)

    async def prepare_streams(self, client: Any) -> None:
        """Resolve the account ``uid`` Gate private watch calls require.

        CCXT never fetches it; every non-spot private channel refuses to
        subscribe without it. The futures accounts endpoint always reports the
        user id, open positions or not. A resolution failure is logged and the
        REST connection stays up; the channels retry and report the stream as
        down until a later connect resolves it.
        """
        if getattr(client, "uid", None):
            return
        uid = await self._fetch_uid(client)
        if uid is None:
            logger.warning("Gate stream uid could not be resolved; private channels will fail")
            return
        # The venue reports the user id as a JSON number; CCXT checks
        # ``len(self.uid)`` before subscribing, which ints do not support.
        client.uid = str(uid)

    async def _fetch_uid(self, client: Any) -> object:
        """Return the account user id from an authenticated account read.

        Every futures position row carries ``info.user`` — open or flat — so
        ``fetch_positions`` is the primary source. The futures accounts
        endpoint 404s on Gate testnet and is kept only as a fallback.
        """
        try:
            positions = await self._adapter._call(
                "fetch_positions", lambda: client.fetch_positions()
            )
        except Exception:
            positions = None
        if isinstance(positions, (list, tuple)):
            for position in positions:
                if not isinstance(position, Mapping):
                    continue
                info = position.get("info")
                if isinstance(info, Mapping):
                    user = info.get("user")
                    if user is not None and user != "":
                        return user
        try:
            accounts = await self._adapter._call(
                "fetch_accounts",
                lambda: client.privateFuturesGetSettleAccounts({"settle": "USDT"}),
            )
        except Exception:
            accounts = None
        candidates: list[object] = []
        if isinstance(accounts, Mapping):
            candidates.append(accounts)
        elif isinstance(accounts, (list, tuple)):
            candidates.extend(accounts)
        for account in candidates:
            if isinstance(account, Mapping):
                user = account.get("user")
                if user is not None and user != "":
                    return user
        return None

    # ------------------------------------------------------------------
    # Translation
    # ------------------------------------------------------------------

    def translate_open_entry(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one REST open order, skipping owned protection legs."""
        if gate_is_protection_text(gate_protection_text(entry)):
            return None
        order = translate_open_order(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="gate",
        )
        return self._normalize_trigger_record(order, entry)

    def translate_stream_order(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one streamed order with the REST translator."""
        if gate_is_protection_text(gate_protection_text(entry)):
            return None
        order = order_from_stream(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="gate",
        )
        return self._normalize_trigger_record(order, entry)

    def _normalize_trigger_record(
        self, order: OrderRecord | None, entry: Mapping[str, object]
    ) -> OrderRecord | None:
        """Report GTC for trigger orders, whose child executes IOC at market."""
        if (
            order is not None
            and self.entry_is_trigger(entry)
            and order.time_in_force is not TimeInForce.GTC
        ):
            return replace(order, time_in_force=TimeInForce.GTC)
        return order

    def translate_stream_position(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> Position:
        """Translate one streamed position leg.

        The channel pushes deltas only — no snapshot at subscribe time — and no
        row carries ``open_time`` or a position id, so the derived leg id
        ``symbol:side:open_time_ms`` cannot be built. Rows resolve to
        ``position_id=None`` and the deduplicator drops them rather than
        guessing; REST ``fetch_positions`` stays authoritative. Verified
        against raw ``futures.positions`` payloads on testnet.
        """
        position = parse_position(entry, instrument=instrument, fallback_time=fallback_time)
        return apply_gate_position_identity(position, entry)

    def normalize_balance_entry(self, entry: Mapping[str, object]) -> Mapping[str, object]:
        """Drop Gate ledger deltas, which cannot express a free balance.

        The futures balances channel pushes per-currency ledger entries
        (``fee``, ``pnl``, ``trade``). Each row carries an absolute
        ``balance`` that tracks REST ``total`` exactly, plus a ``change``
        delta — but never ``available``/``free``/``used``, and margin locks
        produce no message at all. Publishing the total as free would
        overstate available margin by the locked amount, so nothing is
        published and REST ``fetch_balance`` stays authoritative.
        """
        return {"free": {}, "used": {}, "total": {}}

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        adapter = self._adapter
        venue_id = to_gate_client_order_id(client_order_id)
        entry = await self._find_entry(
            client,
            client_order_id,
            venue_id,
            hint=adapter._order_hints.get(client_order_id),
        )
        if entry is None:
            raise OrderNotFoundError(client_order_id)
        symbol = entry.get("symbol")
        order_id = entry.get("id")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("Gate order lookup returned no symbol")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("Gate order lookup returned no order id")
        params: dict[str, object] = {}
        if self.entry_is_trigger(entry):
            params["trigger"] = True
        await adapter._call("cancel_order", lambda: client.cancel_order(order_id, symbol, params))
        # Gate's finished orders listing never surfaces cancelled orders, so
        # the read back goes through the single order endpoint, which serves
        # finished orders directly. The client id refs are kept (not popped)
        # so get_order_by_client_id and fill joins still resolve afterwards.
        result = await self._fetch_order_direct(
            client,
            order_id=order_id,
            symbol=symbol,
            trigger=self.entry_is_trigger(entry),
            client_order_id=client_order_id,
            venue_id=venue_id,
        )
        if result is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        return result

    async def _fetch_order_direct(
        self,
        client: Any,
        *,
        order_id: str,
        symbol: str,
        trigger: bool,
        client_order_id: str,
        venue_id: str,
    ) -> OrderResult | None:
        """Read one order through ``fetch_order``, verifying the echoed client id.

        Unlike the finished orders listings, the single order endpoint serves
        cancelled orders, which makes it the only reliable read back after a
        cancel. ``params={"trigger": True}`` selects the ``price_orders``
        namespace for trigger orders.
        """
        params: dict[str, object] = {"trigger": True} if trigger else {}
        try:
            response = await self._adapter._call(
                "fetch_order",
                lambda: client.fetch_order(order_id, symbol, params),
            )
        except OrderNotFoundError:
            return None
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT fetch_order did not return an order mapping")
        echoed = entry_client_order_id(response, exchange_id="gate")
        if echoed is not None and not is_same_client_order_id(echoed, venue_id, exchange_id="gate"):
            return None
        return self.parse_order_result(
            response,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_gate_client_order_id(client_order_id)
        hint = adapter._order_hints.get(client_order_id)
        platform_id = adapter._order_refs.get(client_order_id)
        if hint is not None and platform_id:
            # The single order endpoint also serves cancelled orders, which
            # the finished orders listings never return; prefer it whenever
            # the session still knows the venue id and symbol.
            direct = await self._fetch_order_direct(
                client,
                order_id=platform_id,
                symbol=hint.symbol,
                trigger=hint.trigger,
                client_order_id=client_order_id,
                venue_id=venue_id,
            )
            if direct is not None:
                return direct
        entry = await self._find_entry(
            client,
            client_order_id,
            venue_id,
            hint=hint,
        )
        if entry is None:
            return None
        return self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through the Gate order listings."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_gate_client_order_id(context.client_order_id)
        hint = adapter._order_hints.get(context.client_order_id)
        if hint is None:
            hint = OrderHint(
                symbol=adapter._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        entry = await self._find_entry(
            client,
            context.client_order_id,
            venue_id,
            hint=hint,
            since=context.submitted_at,
        )
        if entry is not None:
            return adapter._resolution_for(entry, context.client_order_id)
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="Gate open and history lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a snapshot only when the echoed client order id matches."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_gate_client_order_id(context.client_order_id)
        hint = adapter._order_hints.get(context.client_order_id)
        if hint is None:
            hint = OrderHint(
                symbol=adapter._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        entry = await self._find_entry(
            client,
            context.client_order_id,
            venue_id,
            hint=hint,
            since=context.submitted_at,
        )
        if entry is None:
            return None
        echoed = entry_client_order_id(entry, exchange_id="gate")
        if echoed is not None and not is_same_client_order_id(echoed, venue_id, exchange_id="gate"):
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id="gate"
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Fill the derived leg id Gate payloads omit."""
        return apply_gate_position_identity(position, entry)

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return open orders from both the regular and price order spaces."""
        entries = await self._open_entries(client, trigger=False)
        entries.extend(await self._open_entries(client, trigger=True))
        return entries

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch trades per symbol and join them, including fired triggers.

        Gate fills are contract scoped, so the candidate symbols come from
        submission hints, open orders, and open positions, with one settle
        scoped fallback for the flat book restart case. A fired price order
        fills through a spawned child order whose id is unrelated to the
        parent client id. The child trade carries ``text='ao-<parent id>'``,
        which resolves through the known order maps; when the parent is not
        known the finished price order is read directly with ``fetch_order``,
        and a finished listing that already exposes ``info.trade_id`` serves
        as the last fallback.
        """
        adapter = self._adapter
        client = adapter._require_client()
        if since is not None and since.tzinfo is None:
            raise ValueError("since must be timezone-aware (UTC)")
        since_ms = (
            None
            if since is None
            else max(0, int(since.timestamp() * 1000) - FILL_LOOKBACK_MARGIN_MS)
        )
        open_entries = await self.fetch_open_entries(client)
        symbols = await self._trade_symbols(open_entries)
        if symbols:
            trades = await self._fetch_symbol_trades(client, symbols, since_ms)
        else:
            # No hints, positions, or open orders: a trigger that fired while
            # the engine was down still leaves trades on the settle scoped
            # listing, which needs no contract filter.
            trades = await self._fetch_settle_trades(client, since_ms)
        if not trades:
            return {}

        id_map = {platform_id: cid for cid, platform_id in adapter._order_refs.items()}
        id_map.update(order_id_client_map(open_entries, exchange_id="gate"))
        id_map.update(self._child_order_map(open_entries))
        unresolved = any(
            trade_client_order_id(trade, exchange_id="gate") is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved:
            history_since_ms = self._history_since_ms(since)
            history_symbols = set(symbols)
            for trade in trades:
                trade_symbol = trade.get("symbol")
                if isinstance(trade_symbol, str) and trade_symbol.strip():
                    history_symbols.add(trade_symbol)
            history_entries: list[Mapping[str, object]] = []
            for symbol in sorted(history_symbols):
                history_entries.extend(
                    await self._history_entries(
                        client, trigger=False, symbol=symbol, since_ms=history_since_ms
                    )
                )
                history_entries.extend(
                    await self._history_entries(
                        client, trigger=True, symbol=symbol, since_ms=history_since_ms
                    )
                )
            id_map.update(order_id_client_map(history_entries, exchange_id="gate"))
            id_map.update(self._child_order_map(history_entries))
        await self._join_spawned_children(client, trades, id_map)
        return adapter._translate_fills(client, trades, id_map)

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry lives in the Gate ``price_orders`` space."""
        info = entry.get("info")
        if isinstance(info, Mapping) and isinstance(info.get("trigger"), Mapping):
            return True
        return entry.get("triggerPrice") is not None

    # ------------------------------------------------------------------
    # Position protection
    # ------------------------------------------------------------------

    def position_protection_capability(
        self, instrument: Instrument
    ) -> PositionProtectionCapability:
        if not self._supports_protection(instrument):
            return Adapter.position_protection_capability(self._adapter, instrument)
        return PositionProtectionCapability(
            supported=True,
            can_set_stop=True,
            can_set_take_profit=True,
            can_clear_stop=True,
            can_clear_take_profit=True,
            preserves_unmentioned_side=True,
            trigger_bases=frozenset({TrailingBasis.LAST, TrailingBasis.MARK}),
            min_reprice_interval_seconds=0.0,
            reprice_gap=False,
        )

    async def modify_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: TpSlAttachment | None = None,
        stop_loss: TpSlAttachment | None = None,
        trigger_basis: TrailingBasis | None = None,
    ) -> None:
        """Set or reprice protection on one Gate net position.

        Owned protective price orders are cancelled and confirmed gone before
        replacement. An unmentioned side keeps its price and trigger basis.
        """
        if not self._protection_profile(instrument):
            return await super().modify_position_tpsl(
                instrument,
                position_id,
                take_profit=take_profit,
                stop_loss=stop_loss,
                trigger_basis=trigger_basis,
            )
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            await self._clear_owned(client, symbol=symbol, position_id=position_id)
            raise OrderNotFoundError(position_id)
        assert entry is not None
        quantity = signed_position_quantity(entry)

        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        current = self.read_protection(owned, parse_gate_protection_entry)
        take_profit_price = self.merged_protection_price(
            client, symbol, take_profit, current.take_profit
        )
        stop_loss_price = self.merged_protection_price(client, symbol, stop_loss, current.stop_loss)
        take_profit_basis = trigger_basis if take_profit is not None else current.take_profit_basis
        stop_loss_basis = trigger_basis if stop_loss is not None else current.stop_loss_basis

        await self.validate_protection_prices(
            instrument,
            quantity,
            take_profit=take_profit if take_profit is not None else current.take_profit,
            stop_loss=stop_loss if stop_loss is not None else current.stop_loss,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )
        await self._cancel_protection_entries(client, owned)
        await self._await_cancelled(client, symbol=symbol, position_id=position_id)
        await self._place_legs(
            client,
            symbol,
            position_id=position_id,
            quantity=quantity,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )

    async def get_position_tpsl(
        self, instrument: Instrument, position_id: str
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read protection from the owned price orders for one position."""
        if not self._protection_profile(instrument):
            return await super().get_position_tpsl(instrument, position_id)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            return None
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        parsed = self.read_protection(owned, parse_gate_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on one Gate net position.

        Only the named sides are removed; the kept side is re-placed while the
        position stays open. A flat position cancels every owned order and
        re-places nothing.
        """
        if not self._protection_profile(instrument):
            return await super().clear_position_tpsl(
                instrument,
                position_id,
                take_profit=take_profit,
                stop_loss=stop_loss,
            )
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        if not owned:
            return
        current = self.read_protection(owned, parse_gate_protection_entry)
        clear_take_profit = take_profit and current.take_profit is not None
        clear_stop_loss = stop_loss and current.stop_loss is not None
        if not clear_take_profit and not clear_stop_loss:
            return
        remaining_take_profit = None if clear_take_profit else current.take_profit
        remaining_stop_loss = None if clear_stop_loss else current.stop_loss
        remaining_take_profit_basis = None if clear_take_profit else current.take_profit_basis
        remaining_stop_loss_basis = None if clear_stop_loss else current.stop_loss_basis

        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        flat = entry is None or signed_position_quantity(entry) == 0
        if not flat:
            assert entry is not None
            await self.validate_protection_prices(
                instrument,
                signed_position_quantity(entry),
                take_profit=remaining_take_profit,
                stop_loss=remaining_stop_loss,
                take_profit_basis=remaining_take_profit_basis,
                stop_loss_basis=remaining_stop_loss_basis,
            )

        await self._cancel_protection_entries(client, owned)
        await self._await_cancelled(client, symbol=symbol, position_id=position_id)
        if flat or (remaining_take_profit is None and remaining_stop_loss is None):
            return
        assert entry is not None
        await self._place_legs(
            client,
            symbol,
            position_id=position_id,
            quantity=signed_position_quantity(entry),
            take_profit_price=self.protection_price(client, symbol, remaining_take_profit),
            stop_loss_price=self.protection_price(client, symbol, remaining_stop_loss),
            take_profit_basis=remaining_take_profit_basis,
            stop_loss_basis=remaining_stop_loss_basis,
        )

    # ------------------------------------------------------------------
    # Private lookups
    # ------------------------------------------------------------------

    def _history_since_ms(self, reference: datetime | None) -> int | None:
        if reference is None:
            return None
        return max(0, int(reference.timestamp() * 1000) - _CLOSED_LOOKUP_MARGIN_MS)

    async def _trade_symbols(
        self,
        open_entries: list[Mapping[str, object]],
    ) -> list[str]:
        """Return the unified symbols that can carry Gate fills.

        Fills are queried per contract, so the candidate set is the union of
        symbols seen at submission, symbols with open orders, and symbols with
        an open position leg.
        """
        adapter = self._adapter
        symbols = {hint.symbol for hint in adapter._order_hints.values()}
        for entry in open_entries:
            symbol = entry.get("symbol")
            if isinstance(symbol, str) and symbol.strip():
                symbols.add(symbol)
        positions = await adapter.fetch_positions()
        for position in positions:
            platform_symbol = position.instrument.platform_symbol
            if platform_symbol:
                symbols.add(platform_symbol)
        return sorted(symbols)

    async def _fetch_symbol_trades(
        self,
        client: Any,
        symbols: list[str],
        since_ms: int | None,
    ) -> list[Mapping[str, object]]:
        """Page the contract scoped trades listing for each candidate symbol."""
        adapter = self._adapter
        trades: list[Mapping[str, object]] = []
        for symbol in symbols:

            async def fetch_trades_page(offset: int, s: str = symbol) -> Any:
                return await adapter._call(
                    "fetch_my_trades",
                    lambda: client.fetch_my_trades(s, since_ms, PAGE_SIZE, {"offset": offset}),
                )

            trades.extend(
                await fetch_pages(
                    fetch_trades_page,
                    page_size=PAGE_SIZE,
                    max_pages=MAX_PAGES,
                    label=f"fetch_my_trades {symbol}",
                )
            )
        return trades

    async def _fetch_settle_trades(
        self,
        client: Any,
        since_ms: int | None,
    ) -> list[Mapping[str, object]]:
        """Page the settle scoped trades listing without a contract filter.

        ``my_trades/timerange`` treats ``contract`` as optional, so this
        covers every USDT swap on the account — the only way to see fills
        for contracts the adapter holds no hint, position, or open order for.
        """
        return await fetch_pages(
            lambda offset: self._adapter._call(
                "fetch_my_trades",
                lambda: client.fetch_my_trades(None, since_ms, PAGE_SIZE, {"offset": offset}),
            ),
            page_size=PAGE_SIZE,
            max_pages=MAX_PAGES,
            label="fetch_my_trades",
        )

    async def _open_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        symbol: str | None = None,
    ) -> list[Mapping[str, object]]:
        """Read pending orders from one Gate order space.

        ``trigger=True`` selects the ``price_orders`` listing; without it the
        call returns only regular orders. Both listings paginate by offset.
        """
        params: dict[str, object] = {"trigger": True} if trigger else {}
        return await fetch_pages(
            lambda offset: self._adapter._call(
                "fetch_open_orders",
                lambda: client.fetch_open_orders(
                    symbol, None, PAGE_SIZE, {**params, "offset": offset}
                ),
            ),
            page_size=PAGE_SIZE,
            max_pages=MAX_PAGES,
            label="fetch_open_orders",
        )

    async def _history_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        symbol: str | None = None,
        since_ms: int | None = None,
    ) -> list[Mapping[str, object]]:
        """Read finished orders from one Gate order space.

        For trigger orders the swap timerange endpoint does not serve
        ``price_orders``, so the finished listing is read without a venue side
        filter and narrowed client side by timestamp instead. Both listings
        paginate by offset.
        """
        if trigger:
            entries = await fetch_pages(
                lambda offset: self._adapter._call(
                    "fetch_closed_orders",
                    lambda: client.fetch_closed_orders(
                        symbol, None, PAGE_SIZE, {"trigger": True, "offset": offset}
                    ),
                ),
                page_size=PAGE_SIZE,
                max_pages=MAX_PAGES,
                label="fetch_closed_orders",
            )
            if since_ms is None:
                return entries
            return [entry for entry in entries if self._entry_is_recent(entry, since_ms)]
        return await fetch_pages(
            lambda offset: self._adapter._call(
                "fetch_closed_orders",
                lambda: client.fetch_closed_orders(symbol, since_ms, PAGE_SIZE, {"offset": offset}),
            ),
            page_size=PAGE_SIZE,
            max_pages=MAX_PAGES,
            label="fetch_closed_orders",
        )

    @staticmethod
    def _entry_is_recent(entry: Mapping[str, object], since_ms: int) -> bool:
        """Whether a trigger history entry is inside the closed-order window.

        Entries whose timestamp is absent or non numeric are kept; the listing
        itself is already time bounded server side where the venue supports it.
        """
        timestamp = entry.get("timestamp")
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
            return True
        return timestamp >= since_ms

    @staticmethod
    def _entry_list(response: object, operation: str) -> list[Mapping[str, object]]:
        if not isinstance(response, (list, tuple)):
            raise PlatformError(f"CCXT {operation} did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError(f"CCXT {operation} returned a non mapping entry")
            entries.append(entry)
        return entries

    @staticmethod
    def _child_order_map(entries: list[Mapping[str, object]]) -> dict[str, str]:
        """Map a fired trigger's spawned child order id to the parent client id.

        A price order reports ``info.trade_id`` once its trigger fires; fills
        of the child order carry that id in ``order``, so this map joins them
        back to the client order id the parent was submitted under.
        """
        mapping: dict[str, str] = {}
        for entry in entries:
            info = entry.get("info")
            if not isinstance(info, Mapping):
                continue
            child_id = info.get("trade_id")
            # Gate reports trade_id as an integer (0 = never fired), while
            # trade.order arrives as a string — coerce so the join matches.
            if isinstance(child_id, bool) or child_id is None:
                continue
            if isinstance(child_id, int):
                if child_id == 0:
                    continue
                child_id = str(child_id)
            if not isinstance(child_id, str) or not child_id.strip():
                continue
            client_order_id = entry_client_order_id(entry, exchange_id="gate")
            if isinstance(client_order_id, str) and client_order_id.strip():
                mapping[child_id.strip()] = client_order_id
        return mapping

    async def _join_spawned_children(
        self,
        client: Any,
        trades: list[Mapping[str, object]],
        id_map: dict[str, str],
    ) -> None:
        """Join a fired trigger's child fills through the trade's own text.

        Gate spawns the triggered order with ``text='ao-<parent order id>'``,
        which rides on the trade itself. The parent id resolves through
        *id_map* when the trigger was submitted by this adapter; on a fresh
        adapter the finished ``price_orders`` listing can lag the fill by
        minutes, so the parent is read directly through ``fetch_order`` —
        the single order endpoint serves finished orders immediately. A
        ``ccxt-`` key is the orphan placeholder, not a client id, so the
        join overrides it — stream order payloads otherwise pin the spawned
        child to its own synthesized id before this join can run.
        """
        parents: dict[str, str | None] = {}
        for trade in trades:
            order_id = trade_order_id(trade)
            if order_id is None:
                continue
            existing = id_map.get(order_id)
            if existing is not None and not existing.startswith("ccxt-"):
                continue
            info = trade.get("info")
            text = trade.get("text")
            if not isinstance(text, str) or not text.strip():
                text = info.get("text") if isinstance(info, Mapping) else None
            if not isinstance(text, str) or not text.startswith("ao-"):
                continue
            parent_id = text[3:].strip()
            if not parent_id:
                continue
            parent_cid = id_map.get(parent_id)
            if parent_cid is None:
                if parent_id not in parents:
                    parents[parent_id] = await self._spawned_parent_client_id(
                        client, parent_id, trade.get("symbol")
                    )
                parent_cid = parents[parent_id]
                if parent_cid is not None:
                    id_map.setdefault(parent_id, parent_cid)
            if parent_cid is not None:
                id_map[order_id] = parent_cid

    async def _spawned_parent_client_id(
        self,
        client: Any,
        parent_id: str,
        symbol: object,
    ) -> str | None:
        """Read a fired price order directly and return its client order id.

        The ``ao-`` trade text names the parent in the ``price_orders``
        space, so the lookup must carry the trigger flag. A missing or
        unreadable parent leaves the fill on its ``ccxt-`` key for the next
        poll rather than failing the whole fills read.
        """
        try:
            entry = await self._adapter._call(
                "fetch_order",
                lambda: client.fetch_order(
                    parent_id,
                    symbol if isinstance(symbol, str) else None,
                    {"trigger": True},
                ),
            )
        except Exception as exc:
            logger.info("gate ao-join parent lookup failed for %s: %s", parent_id, exc)
            return None
        if not isinstance(entry, Mapping):
            return None
        client_order_id = entry_client_order_id(entry, exchange_id="gate")
        if isinstance(client_order_id, str) and client_order_id.strip():
            return client_order_id
        return None

    def _match_entry(
        self,
        entries: list[Mapping[str, object]],
        client_order_id: str,
        venue_id: str,
    ) -> Mapping[str, object] | None:
        adapter = self._adapter
        matches = [
            entry
            for entry in entries
            if is_same_client_order_id(
                entry_client_order_id(entry, exchange_id="gate"),
                venue_id,
                exchange_id="gate",
            )
        ]
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError("Gate listing returned multiple orders for one client order id")
        match = matches[0]
        symbol = match.get("symbol")
        if isinstance(symbol, str) and symbol.strip():
            adapter._order_hints[client_order_id] = OrderHint(
                symbol=symbol, trigger=self.entry_is_trigger(match)
            )
        return match

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        venue_id: str,
        *,
        hint: OrderHint | None,
        since: datetime | None = None,
    ) -> Mapping[str, object] | None:
        """Find one order by client id across both Gate order spaces.

        Gate order lists carry no client id filter, so every listing is scanned
        and matched on the echoed ``text``. Open spaces are checked first,
        then finished history.
        """
        symbol = hint.symbol if hint is not None else None
        since_ms = self._history_since_ms(since)

        for trigger in (False, True):
            entries = await self._open_entries(client, trigger=trigger, symbol=symbol)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        for trigger in (False, True):
            entries = await self._history_entries(
                client, trigger=trigger, symbol=symbol, since_ms=since_ms
            )
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        return None

    def _protection_profile(self, instrument: Instrument) -> bool:
        """Whether the configured profile can carry owned protective orders."""
        profile = self._adapter._config.profile_key
        return (
            profile.market_type is CcxtMarketType.SWAP
            and profile.subtype == "linear"
            and self._adapter._config.account_mode == "net"
            and instrument.asset_class is AssetClass.FUTURES
        )

    def _supports_protection(self, instrument: Instrument) -> bool:
        adapter = self._adapter
        return (
            self._protection_profile(instrument)
            and adapter._client is not None
            and adapter._connected
        )

    async def _position_entry(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> Mapping[str, object] | None:
        """Return the raw position entry for *position_id*, or ``None``."""
        adapter = self._adapter

        def fetch_positions() -> Any:
            return client.fetch_positions()

        page = await adapter._call("fetch_positions", fetch_positions)
        if not isinstance(page, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        matches: list[Mapping[str, object]] = []
        for entry in page:
            if not isinstance(entry, Mapping):
                continue
            if entry.get("symbol") != symbol:
                continue
            if gate_position_leg_id(entry) == position_id:
                matches.append(entry)
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"Gate returned multiple positions for id {position_id!r} on {symbol}"
            )
        return matches[0]

    async def _protection_entries(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> list[Mapping[str, object]]:
        """Return the adapter's pending protective price orders for one position."""
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(symbol, None, None, {"trigger": True}),
        )
        entries = self._entry_list(response, "fetch_open_orders")
        return [
            entry
            for entry in entries
            if entry.get("symbol") == symbol
            and is_gate_protection_entry(entry, position_id=position_id)
        ]

    async def _cancel_protection_entries(
        self,
        client: Any,
        entries: list[Mapping[str, object]],
    ) -> None:
        """Cancel owned protective price orders through the trigger cancel."""
        adapter = self._adapter
        for entry in entries:
            order_id = entry.get("id")
            symbol = entry.get("symbol")
            if not isinstance(order_id, str) or not order_id.strip():
                raise PlatformError("Gate protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("Gate protective order has no symbol")

            async def cancel_one(
                venue_id: str = order_id,
                market_symbol: str = symbol,
            ) -> Any:
                return await client.cancel_order(venue_id, market_symbol, {"trigger": True})

            try:
                await adapter._call("cancel_order", cancel_one)
            except OrderNotFoundError:
                continue

    async def _await_cancelled(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> None:
        await self._adapter._await_owned_cancelled(
            lambda: self._protection_entries(client, symbol=symbol, position_id=position_id)
        )

    async def _clear_owned(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> None:
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        if not owned:
            return
        await self._cancel_protection_entries(client, owned)
        await self._await_cancelled(client, symbol=symbol, position_id=position_id)

    async def _place_legs(
        self,
        client: Any,
        symbol: str,
        *,
        position_id: str,
        quantity: Decimal,
        take_profit_price: str | None,
        stop_loss_price: str | None,
        take_profit_basis: TrailingBasis | None,
        stop_loss_basis: TrailingBasis | None,
    ) -> None:
        """Place the owned protective price orders for one position.

        Each leg is a reduce only market on trigger order on the side opposite
        the position, sized to the full position quantity.
        """
        if take_profit_price is None and stop_loss_price is None:
            return
        if quantity == 0:
            raise PlatformError("a protective order needs a non zero position quantity")
        adapter = self._adapter
        amount = adapter._format_amount(client, symbol, abs(quantity))
        side = "sell" if quantity > 0 else "buy"
        take_profit_id, stop_loss_id = gate_protection_client_order_ids(
            position_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_type=self._price_type_text(take_profit_basis),
            stop_loss_type=self._price_type_text(stop_loss_basis),
        )
        legs = (
            ("takeProfitPrice", take_profit_price, take_profit_id, take_profit_basis),
            ("stopLossPrice", stop_loss_price, stop_loss_id, stop_loss_basis),
        )
        for alias, leg_price, leg_id, leg_basis in legs:
            if leg_price is None or leg_id is None:
                continue
            params: dict[str, object] = {
                "clientOrderId": leg_id,
                alias: leg_price,
                "reduceOnly": True,
            }
            price_type = gate_trigger_price_type(leg_basis)
            if price_type is not None:
                params["price_type"] = price_type

            async def place(
                p: dict[str, object] = params,
            ) -> Any:
                return await client.create_order(symbol, "market", side, amount, None, p)

            response = await adapter._call("place_order", place)
            if not isinstance(response, Mapping) or not response.get("id"):
                raise PlatformError("CCXT create_order response placed no protective order")

    @staticmethod
    def _price_type_text(basis: TrailingBasis | None) -> str | None:
        """Return the ``price_type`` text hashed into a protection id."""
        if basis is None:
            return None
        return str(gate_trigger_price_type(basis))
