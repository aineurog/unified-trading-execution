"""Bitget linear swap behavior.

Bitget scopes every listing by product type, separates regular orders from plan
(trigger) orders, and exposes position protection through two different account
APIs depending on whether the account is classic or unified (UTA). UTA payloads
carry no position id, so the leg identity is derived from symbol, side, and the
venue reported open time. This module owns each of those divergences; the
generic mechanics stay in the adapter.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from unified_trading_execution.adapter import (
    Adapter,
    PositionProtectionCapability,
)
from unified_trading_execution.ccxt.orders import (
    entry_client_order_id,
    is_same_client_order_id,
    parse_order_result,
    to_bitget_client_order_id,
)
from unified_trading_execution.ccxt.positions import (
    apply_bitget_position_identity,
    bitget_position_leg_id,
)
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    bitget_protection_plan_type,
    build_bitget_position_tpsl_request,
    build_bitget_uta_position_tpsl_request,
    is_bitget_protection_entry,
    parse_bitget_protection_entry,
)
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    order_id_client_map,
    to_platform_order_snapshot,
    trade_client_order_id,
    trade_order_id,
)
from unified_trading_execution.ccxt.venues.base import (
    SUPPORTED_ORDER_TYPES,
    OrderHint,
    VenueBehavior,
    signed_position_quantity,
)
from unified_trading_execution.errors import (
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
    UnsupportedOrderTypeError,
)
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.enums import AssetClass, OrderType
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    OrderRecoveryContext,
    OrderResolution,
    OrderResolutionKind,
    OrderResult,
    PlatformOrderSnapshot,
    TpSlAttachment,
    UnifiedOrder,
)
from unified_trading_execution.types.position import Position

_BITGET_MAX_ENTRIES_PER_REQUEST = 100
_BITGET_HISTORY_WINDOW = timedelta(days=7)
_CLOSED_LOOKUP_MARGIN_MS = 3_600_000


class BitgetLinearSwapBehavior(VenueBehavior):
    """Bitget linear swaps in the demo environment."""

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        return to_bitget_client_order_id(client_order_id)

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def declared_order_types(self) -> frozenset[OrderType]:
        """Return the order types this account can place.

        A UTA account, or an account whose type is not configured, must not
        advertise generic trigger orders because the guard refuses them.
        """
        if self._adapter._config.options.get("uta") is not False:
            return SUPPORTED_ORDER_TYPES - {OrderType.STOP, OrderType.STOP_LIMIT}
        return SUPPORTED_ORDER_TYPES

    def validate_order(self, order: UnifiedOrder) -> None:
        """Refuse a generic trigger order on an account that cannot express it."""
        if order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT) and self._uses_uta():
            raise UnsupportedOrderTypeError(
                "Bitget UTA does not support generic STOP/STOP_LIMIT through CCXT "
                "create_order; refusing to send triggerPrice as a regular order"
            )

    def apply_environment(self, client: Any) -> None:
        """Select Bitget demo trading through the paper trading flag."""
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment is not CcxtEnvironment.DEMO:
            raise PlatformConnectionError(
                f"Bitget provides only a demo environment, not {environment.value}"
            )
        client.enable_demo_trading(True)

    def _uses_uta(self) -> bool:
        """Return the configured Bitget account type.

        CCXT's own detection catches a failed settings probe and caches the
        result as a classic account, so reading the client options would make a
        failed probe indistinguishable from a real classic account. Only an
        explicit value in the adapter configuration is accepted. An unknown
        account type fails closed instead of forwarding a trigger as a regular
        order.
        """
        uta_option = self._adapter._config.options.get("uta")
        if isinstance(uta_option, bool):
            return uta_option
        raise PlatformError(
            "Bitget account type is not configured; set options['uta'] to True "
            "or False before placing trigger orders"
        )

    def _client_filter_supported(self) -> bool:
        """Whether this account filters a listing by client order id.

        The UTA order and strategy listings ignore the filter and forward the
        field to the venue as an unknown parameter, so it is sent only for a
        confirmed classic account.
        """
        return self._adapter._config.options.get("uta") is False

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        adapter = self._adapter
        venue_id = to_bitget_client_order_id(client_order_id)
        entry = await self._find_entry(
            client,
            client_order_id,
            venue_id,
            hint=adapter._order_hints.get(client_order_id),
        )
        if entry is None:
            raise OrderNotFoundError(client_order_id)
        symbol = entry.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("Bitget order lookup returned no symbol")
        params: dict[str, object] = {"clientOrderId": venue_id}
        if self.entry_is_trigger(entry):
            params["trigger"] = True
        await adapter._call("cancel_order", lambda: client.cancel_order(venue_id, symbol, params))
        result = await adapter.get_order_by_client_id(client_order_id)
        if result is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        adapter._order_refs.pop(client_order_id, None)
        adapter._order_hints.pop(client_order_id, None)
        return result

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_bitget_client_order_id(client_order_id)
        entry = await self._find_entry(
            client,
            client_order_id,
            venue_id,
            hint=adapter._order_hints.get(client_order_id),
        )
        if entry is None:
            return None
        return parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
            exchange_id="bitget",
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through the Bitget listings.

        The symbol comes from the submission hint or the intent's instrument,
        and every listing is filtered by ``clientOid``. Absence is reported
        only after the open, history, and plan listings all complete empty.
        """
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_bitget_client_order_id(context.client_order_id)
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
            detail="Bitget open and history lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a snapshot only when the echoed client order id matches."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_bitget_client_order_id(context.client_order_id)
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
        echoed = entry_client_order_id(entry, exchange_id="bitget")
        if echoed is not None and not is_same_client_order_id(
            echoed, venue_id, exchange_id="bitget"
        ):
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id="bitget"
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_position_entries(self, client: Any) -> object:
        """Read positions for both USDT and USDC margined linear futures."""
        entries: list[object] = []
        for product_type in self._product_types():

            def fetch_page(pt: str = product_type) -> Any:
                return client.fetch_positions(None, {"productType": pt})

            page = await self._adapter._call("fetch_positions", fetch_page)
            if not isinstance(page, (list, tuple)):
                raise PlatformError("CCXT fetch_positions did not return a list")
            entries.extend(page)
        return entries

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Derive the leg id and real open time UTA payloads omit."""
        return apply_bitget_position_identity(position, entry)

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        entries: list[Mapping[str, object]] = []
        for product_type in self._product_types():
            entries.extend(
                await self._open_entries(client, trigger=False, product_type=product_type)
            )
            entries.extend(
                await self._open_entries(client, trigger=True, product_type=product_type)
            )
        return entries

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return False
        plan_type = info.get("planType")
        return isinstance(plan_type, str) and plan_type.strip() != ""

    def normalize_balance_entry(self, entry: Mapping[str, object]) -> Mapping[str, object]:
        """Return *entry* with ``used`` carrying the balance not freely available.

        The UTA account topic reports ``free`` as the equity adjusted available
        amount while ``total`` stays the wallet balance, so ``free + used`` can
        differ from ``total`` by the unrealized PnL drift. The residual is the
        honest "not free" amount; assigning it to ``used`` keeps the invariant
        the shared parser enforces.
        """
        free_map = entry.get("free")
        used_map = entry.get("used")
        total_map = entry.get("total")
        if not (
            isinstance(free_map, Mapping)
            and isinstance(used_map, Mapping)
            and isinstance(total_map, Mapping)
        ):
            return entry
        adjusted = dict(used_map)
        changed = False
        for currency, raw_total in total_map.items():
            try:
                total = Decimal(str(raw_total))
                free = Decimal(str(free_map.get(currency, 0)))
                used = Decimal(str(used_map.get(currency, 0)))
            except (ValueError, ArithmeticError):
                continue
            residual = total - free
            if total != free + used and residual >= 0:
                adjusted[currency] = float(residual)
                changed = True
        if not changed:
            return entry
        normalized = dict(entry)
        normalized["used"] = adjusted
        return normalized

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch trades per candidate symbol and join them by client order id.

        Bitget fills are symbol scoped, so the open order listing and the known
        order hints first establish which symbols can have trades. History is
        scanned only for a trade whose order is still unresolved.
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
        open_entries: list[Mapping[str, object]] = []
        for product_type in self._product_types():
            open_entries.extend(
                await self._open_entries(client, trigger=False, product_type=product_type)
            )
            open_entries.extend(
                await self._open_entries(client, trigger=True, product_type=product_type)
            )
        symbols = await self._trade_symbols(open_entries)
        trades: list[Mapping[str, object]] = []
        for symbol in symbols:

            def fetch_trades(s: str = symbol) -> Any:
                return client.fetch_my_trades(
                    s,
                    since_ms,
                    None,
                    {
                        "paginate": True,
                        "maxEntriesPerRequest": _BITGET_MAX_ENTRIES_PER_REQUEST,
                    },
                )

            page = await adapter._call("fetch_my_trades", fetch_trades)
            trades.extend(self._entry_list(page, "fetch_my_trades"))
        if not trades:
            return {}

        id_map = {platform_id: client_id for client_id, platform_id in adapter._order_refs.items()}
        id_map.update(order_id_client_map(open_entries, exchange_id="bitget"))
        unresolved = any(
            trade_client_order_id(trade, exchange_id="bitget") is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved:
            history_since_ms = self._history_since_ms(since)
            history_entries: list[Mapping[str, object]] = []
            for symbol in symbols:
                for trigger in (False, True):
                    history_entries.extend(
                        await self._history_entries(
                            client,
                            trigger=trigger,
                            symbol=symbol,
                            since_ms=history_since_ms,
                        )
                    )
            id_map.update(order_id_client_map(history_entries, exchange_id="bitget"))
        return adapter._translate_fills(client, trades, id_map)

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
        """Set or reprice protection on one Bitget net position.

        Owned Classic TPSL plans or UTA TPSL strategy orders are cancelled and
        confirmed gone before replacement. An unmentioned side keeps its price
        and trigger type.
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
        quantity = signed_position_quantity(entry)

        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        current = self.read_protection(owned, parse_bitget_protection_entry)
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
        request = await self._tpsl_request(
            client,
            symbol,
            entry,
            position_id=position_id,
            quantity=quantity,
            hedged=self._hedged(entry),
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )
        await self._place_protection(client, request)

    async def get_position_tpsl(
        self, instrument: Instrument, position_id: str
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read protection from the owned TPSL plan orders for one position."""
        if not self._protection_profile(instrument):
            return await super().get_position_tpsl(instrument, position_id)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            return None
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        parsed = self.read_protection(owned, parse_bitget_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on one Bitget net position.

        Only the named sides are removed; the kept side is re-placed through
        ``place-pos-tpsl`` while the position stays open. A flat position
        cancels every owned order and re-places nothing.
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
        current = self.read_protection(owned, parse_bitget_protection_entry)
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
        request = await self._tpsl_request(
            client,
            symbol,
            entry,
            position_id=position_id,
            quantity=signed_position_quantity(entry),
            hedged=self._hedged(entry),
            take_profit_price=self.protection_price(client, symbol, remaining_take_profit),
            stop_loss_price=self.protection_price(client, symbol, remaining_stop_loss),
            take_profit_basis=remaining_take_profit_basis,
            stop_loss_basis=remaining_stop_loss_basis,
        )
        await self._place_protection(client, request)

    # ------------------------------------------------------------------
    # Private lookups
    # ------------------------------------------------------------------

    def _product_types(self) -> tuple[str, ...]:
        """Return the product types a linear profile must cover."""
        if self._adapter._config.profile_key.subtype == "linear":
            return ("USDT-FUTURES", "USDC-FUTURES")
        return ("COIN-FUTURES",)

    def _history_since_ms(self, reference: datetime | None) -> int:
        now = datetime.now(UTC)
        floor = now - _BITGET_HISTORY_WINDOW
        if reference is not None:
            floor = max(floor, reference - timedelta(milliseconds=_CLOSED_LOOKUP_MARGIN_MS))
        return max(0, int(floor.timestamp() * 1000))

    async def _trade_symbols(
        self,
        open_entries: list[Mapping[str, object]],
    ) -> list[str]:
        """Return the unified symbols that can carry Bitget fills.

        Fills are queried per symbol, so the candidate set is the union of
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

    async def _open_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        plan_type: str | None = None,
        product_type: str | None = None,
        symbol: str | None = None,
        client_order_id: str | None = None,
    ) -> list[Mapping[str, object]]:
        """Read pending orders, regular or plan, for one product type.

        ``trigger=True`` selects the plan order endpoint (``normal_plan``);
        ``plan_type`` selects another plan listing such as ``profit_loss`` for
        position TPSL orders. A symbol scoped call lets CCXT derive the product
        type. ``clientOrderId`` is filtered server side only for a confirmed
        classic account; the UTA listing ignores it, so it is not sent there.
        """
        params: dict[str, object] = {
            "type": "swap",
            "paginate": True,
            "maxEntriesPerRequest": _BITGET_MAX_ENTRIES_PER_REQUEST,
        }
        if product_type is not None:
            params["productType"] = product_type
        if plan_type is not None:
            params["planType"] = plan_type
        elif trigger:
            params["trigger"] = True
        if client_order_id is not None and self._client_filter_supported():
            params["clientOrderId"] = client_order_id
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(symbol, None, None, params),
        )
        return self._entry_list(response, "fetch_open_orders")

    async def _history_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        product_type: str | None = None,
        symbol: str | None = None,
        since_ms: int | None = None,
        client_order_id: str | None = None,
    ) -> list[Mapping[str, object]]:
        """Read filled and canceled orders, regular or plan.

        ``fetch_closed_orders`` keeps only filled orders, so the combined
        canceled-and-closed listing is used directly; both statuses stay in
        the entries for the caller to interpret. ``clientOrderId`` is filtered
        server side only for a confirmed classic account.
        """
        params: dict[str, object] = {
            "paginate": True,
            "maxEntriesPerRequest": _BITGET_MAX_ENTRIES_PER_REQUEST,
        }
        if product_type is not None:
            params["productType"] = product_type
        if trigger:
            params["trigger"] = True
        if client_order_id is not None and self._client_filter_supported():
            params["clientOrderId"] = client_order_id
        response = await self._adapter._call(
            "fetch_canceled_and_closed_orders",
            lambda: client.fetch_canceled_and_closed_orders(symbol, since_ms, None, params),
        )
        return self._entry_list(response, "fetch_canceled_and_closed_orders")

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
                entry_client_order_id(entry, exchange_id="bitget"),
                venue_id,
                exchange_id="bitget",
            )
        ]
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError("Bitget listing returned multiple orders for one client order id")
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
        """Find one order by client id across regular and plan orders.

        Every listing is filtered by ``clientOid`` server side, so each call
        returns at most the matching order. A known symbol also allows the
        direct order detail lookup for regular orders first.
        """
        adapter = self._adapter
        symbol = hint.symbol if hint is not None else None
        since_ms = None
        if since is not None:
            since_ms = max(0, int(since.timestamp() * 1000) - _CLOSED_LOOKUP_MARGIN_MS)
        # A symbol scoped call derives the product type from the market, so the
        # explicit product type list only applies to account wide lookups.
        product_types: tuple[str | None, ...] = (
            (None,) if symbol is not None else self._product_types()
        )

        if symbol is not None:
            try:
                response = await adapter._call(
                    "fetch_order",
                    lambda: client.fetch_order(venue_id, symbol, {"clientOrderId": venue_id}),
                )
            except OrderNotFoundError:
                response = None
            if isinstance(response, Mapping) and response.get("id"):
                adapter._order_hints[client_order_id] = OrderHint(symbol=symbol, trigger=False)
                return response

        for product_type in product_types:
            for trigger in (False, True):
                entries = await self._open_entries(
                    client,
                    trigger=trigger,
                    product_type=product_type,
                    symbol=symbol,
                    client_order_id=venue_id,
                )
                match = self._match_entry(entries, client_order_id, venue_id)
                if match is not None:
                    return match
        for product_type in product_types:
            for trigger in (False, True):
                entries = await self._history_entries(
                    client,
                    trigger=trigger,
                    product_type=product_type,
                    symbol=symbol,
                    since_ms=since_ms,
                    client_order_id=venue_id,
                )
                match = self._match_entry(entries, client_order_id, venue_id)
                if match is not None:
                    return match
        return None

    def _protection_profile(self, instrument: Instrument) -> bool:
        """Whether the configured profile can carry owned TPSL plan orders."""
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
        matches: list[Mapping[str, object]] = []
        for product_type in self._product_types():

            def fetch_page(pt: str = product_type) -> Any:
                return client.fetch_positions(None, {"productType": pt})

            page = await adapter._call("fetch_positions", fetch_page)
            if not isinstance(page, (list, tuple)):
                raise PlatformError("CCXT fetch_positions did not return a list")
            for entry in page:
                if not isinstance(entry, Mapping):
                    continue
                # UTA entries carry no venue id; match the derived leg id.
                if entry.get("symbol") != symbol:
                    continue
                if entry.get("id") == position_id or bitget_position_leg_id(entry) == position_id:
                    matches.append(entry)
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"Bitget returned multiple positions for id {position_id!r} on {symbol}"
            )
        return matches[0]

    async def _protection_entries(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> list[Mapping[str, object]]:
        """Return the adapter's pending TPSL plan orders for one position."""
        adapter = self._adapter
        if self._uses_uta():
            response = await adapter._call(
                "fetch_open_orders",
                lambda: client.fetch_open_orders(
                    symbol,
                    None,
                    None,
                    {"trigger": True, "type": "tpsl"},
                ),
            )
            entries = self._entry_list(response, "fetch_open_orders")
            return [
                entry
                for entry in entries
                if is_bitget_protection_entry(entry, position_id=position_id)
            ]
        entries = await self._open_entries(
            client,
            trigger=False,
            plan_type="profit_loss",
            symbol=symbol,
        )
        return [
            entry for entry in entries if is_bitget_protection_entry(entry, position_id=position_id)
        ]

    async def _cancel_protection_entries(
        self,
        client: Any,
        entries: list[Mapping[str, object]],
    ) -> None:
        """Cancel owned TPSL plan orders through the plan cancel endpoint."""
        adapter = self._adapter
        uta = self._uses_uta()
        for entry in entries:
            order_id = entry.get("id")
            symbol = entry.get("symbol")
            if not isinstance(order_id, str) or not order_id.strip():
                raise PlatformError("Bitget protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("Bitget protective order has no symbol")
            params: dict[str, object] = {"trigger": True}
            if not uta:
                params["planType"] = bitget_protection_plan_type(entry)

            async def cancel_one(
                venue_id: str = order_id,
                market_symbol: str = symbol,
                cancel_params: dict[str, object] = params,
            ) -> Any:
                return await client.cancel_order(venue_id, market_symbol, cancel_params)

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

    async def _place_protection(
        self,
        client: Any,
        request: dict[str, object],
    ) -> None:
        """Submit one position TPSL request and reject a venue refusal."""
        adapter = self._adapter
        if self._uses_uta():
            response = await adapter._call(
                "place_order",
                lambda: client.privateUtaPostV3TradePlaceStrategyOrder(request),
            )
            if not isinstance(response, Mapping) or not response.get("data"):
                raise PlatformError("CCXT UTA strategy-order response placed no protection")
            return
        response = await adapter._call(
            "place_order",
            lambda: client.privateMixPostV2MixOrderPlacePosTpsl(request),
        )
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT place-pos-tpsl response is not a mapping")
        if not response.get("data"):
            raise PlatformError("CCXT place-pos-tpsl response placed no orders")

    async def _tpsl_request(
        self,
        client: Any,
        symbol: str,
        position_entry: Mapping[str, object],
        *,
        position_id: str,
        quantity: Decimal,
        hedged: bool,
        take_profit_price: str | None,
        stop_loss_price: str | None,
        take_profit_basis: TrailingBasis | None,
        stop_loss_basis: TrailingBasis | None,
    ) -> dict[str, object]:
        """Translate a protective request for the active account API."""
        market = client.market(symbol)
        venue_symbol = market.get("id")
        if not isinstance(venue_symbol, str) or not venue_symbol.strip():
            raise PlatformError(f"Bitget market {symbol!r} has no venue id")
        settle = market.get("settleId")
        if not isinstance(settle, str) or not settle.strip():
            raise PlatformError(f"Bitget market {symbol!r} has no settle currency")
        settle = settle.strip().upper()
        if self._uses_uta():
            return build_bitget_uta_position_tpsl_request(
                position_id=position_id,
                venue_symbol=venue_symbol.strip(),
                product_type=f"{settle}-FUTURES",
                quantity=quantity,
                hedged=hedged,
                margin_mode=self._margin_mode(position_entry),
                take_profit_price=take_profit_price,
                stop_loss_price=stop_loss_price,
                take_profit_basis=take_profit_basis,
                stop_loss_basis=stop_loss_basis,
            )
        return build_bitget_position_tpsl_request(
            position_id=position_id,
            venue_symbol=venue_symbol.strip(),
            product_type=f"{settle}-FUTURES",
            margin_coin=settle,
            quantity=quantity,
            hedged=hedged,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )

    @staticmethod
    def _margin_mode(entry: Mapping[str, object]) -> str | None:
        margin_mode = entry.get("marginMode")
        info = entry.get("info")
        if not isinstance(margin_mode, str) and isinstance(info, Mapping):
            margin_mode = info.get("marginMode")
        if not isinstance(margin_mode, str):
            return None
        normalized = margin_mode.strip().lower()
        if normalized in ("cross", "crossed"):
            return "crossed"
        if normalized == "isolated":
            return "isolated"
        raise PlatformError(f"Bitget position has unsupported margin mode {margin_mode!r}")

    @staticmethod
    def _hedged(entry: Mapping[str, object]) -> bool:
        """Return whether the position entry reports hedge position mode."""
        hedged = entry.get("hedged")
        if hedged is not None:
            return hedged is True
        info = entry.get("info")
        if isinstance(info, Mapping):
            mode = info.get("posMode") or info.get("holdMode")
            if isinstance(mode, str):
                return mode.strip().lower() == "hedge_mode"
        return False
