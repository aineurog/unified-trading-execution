"""OKX linear swap behavior.

OKX routes trigger and alias orders through the algorithm endpoint, caps client
order ids at 32 alphanumeric characters, scopes positions and order history by
instrument type, and expresses position protection as owned ``conditional`` or
``oco`` algo orders. This module owns each of those divergences; the generic
mechanics stay in the adapter.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from unified_trading_execution.adapter import (
    Adapter,
    PositionProtectionCapability,
)
from unified_trading_execution.ccxt.orders import (
    entry_client_order_id,
    is_same_client_order_id,
    to_okx_client_order_id,
)
from unified_trading_execution.ccxt.profiles import CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    OkxProtectionOrder,
    build_okx_protection_order,
    is_okx_protection_entry,
    parse_okx_protection_entry,
)
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    MAX_PAGES,
    PAGE_SIZE,
    linked_algo_client_map,
    order_id_client_map,
    to_platform_order_snapshot,
    trade_client_order_id,
    trade_order_id,
)
from unified_trading_execution.ccxt.venues.base import (
    CLOSED_LOOKUP_MARGIN_MS,
    OrderHint,
    VenueBehavior,
    signed_position_quantity,
)
from unified_trading_execution.errors import (
    InvalidOrderError,
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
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
)

_OKX_MAX_ENTRIES_PER_REQUEST = 100
_OKX_HISTORY_WINDOW = timedelta(days=7)
_OKX_ALGO_ORDER_TYPES = frozenset(
    {"trigger", "conditional", "oco", "move_order_stop", "iceberg", "twap"}
)


class OkxLinearSwapBehavior(VenueBehavior):
    """OKX linear swaps in the demo environment."""

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        return to_okx_client_order_id(client_order_id)

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def apply_environment(self, client: Any) -> None:
        """Select the OKX demo environment through the simulated trading flag."""
        from unified_trading_execution.ccxt.profiles import CcxtEnvironment

        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment is not CcxtEnvironment.DEMO:
            raise PlatformConnectionError(
                f"OKX provides only a demo environment, not {environment.value}"
            )
        client.set_sandbox_mode(True)

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        adapter = self._adapter
        venue_id = to_okx_client_order_id(client_order_id)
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
            raise PlatformError("OKX order lookup returned no symbol")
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
        from unified_trading_execution.ccxt.orders import parse_order_result

        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_okx_client_order_id(client_order_id)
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
            exchange_id="okx",
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_okx_client_order_id(context.client_order_id)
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
        if datetime.now(UTC) - context.submitted_at > _OKX_HISTORY_WINDOW:
            return OrderResolution(
                kind=OrderResolutionKind.INDETERMINATE,
                detail="Submission predates the OKX seven day order history window",
            )
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="OKX open, closed, and canceled lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_okx_client_order_id(context.client_order_id)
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
        echoed = entry_client_order_id(entry, exchange_id="okx")
        if echoed is not None and not is_same_client_order_id(echoed, venue_id, exchange_id="okx"):
            return None
        return to_platform_order_snapshot(entry, fallback_time=datetime.now(UTC), exchange_id="okx")

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_position_entries(self, client: Any) -> object:
        # OKX requires an instrument family and does not default to the
        # configured swap type for this endpoint.
        return await self._adapter._call(
            "fetch_positions",
            lambda: client.fetch_positions(None, {"instType": self._inst_type()}),
        )

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        entries = await self._open_entries(client, trigger=False)
        entries.extend(await self._open_entries(client, trigger=True))
        return entries

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return False
        algo_id = info.get("algoId")
        if isinstance(algo_id, str) and algo_id.strip():
            return True
        ord_type = info.get("ordType")
        return isinstance(ord_type, str) and ord_type in _OKX_ALGO_ORDER_TYPES

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        adapter = self._adapter
        client = adapter._require_client()
        if since is not None and since.tzinfo is None:
            raise ValueError("since must be timezone-aware (UTC)")
        since_ms = (
            None
            if since is None
            else max(0, int(since.timestamp() * 1000) - FILL_LOOKBACK_MARGIN_MS)
        )
        response = await adapter._call(
            "fetch_my_trades",
            lambda: client.fetch_my_trades(
                None,
                since_ms,
                None,
                {
                    "paginate": True,
                    "maxEntriesPerRequest": _OKX_MAX_ENTRIES_PER_REQUEST,
                },
            ),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_my_trades did not return a list")
        trades: list[Mapping[str, object]] = []
        for trade in response:
            if not isinstance(trade, Mapping):
                raise PlatformError("CCXT fetch_my_trades returned a non mapping entry")
            trades.append(trade)
        if not trades:
            return {}

        id_map = {platform_id: client_id for client_id, platform_id in adapter._order_refs.items()}
        open_regular = await self._open_entries(client, trigger=False)
        open_trigger = await self._open_entries(client, trigger=True)
        open_entries = open_regular + open_trigger
        id_map.update(order_id_client_map(open_entries, exchange_id="okx"))

        unresolved = any(
            trade_client_order_id(trade, exchange_id="okx") is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved:
            history_since_ms = self._history_since_ms(since)
            closed_regular = await self._closed_entries(
                client, trigger=False, since_ms=history_since_ms
            )
            closed_trigger = await self._closed_entries(
                client, trigger=True, since_ms=history_since_ms
            )
            canceled_regular = await self._canceled_entries(
                client, trigger=False, since_ms=history_since_ms
            )
            canceled_trigger = await self._canceled_entries(
                client, trigger=True, since_ms=history_since_ms
            )
            history_entries = closed_regular + canceled_regular
            algo_map = order_id_client_map(
                open_trigger + closed_trigger + canceled_trigger, exchange_id="okx"
            )
            id_map.update(order_id_client_map(history_entries, exchange_id="okx"))
            id_map.update(linked_algo_client_map(open_regular + history_entries, algo_map))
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
        current = self.read_protection(owned, parse_okx_protection_entry)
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
        await self._cancel_entries(client, owned)
        await self._await_cancelled(client, symbol=symbol, position_id=position_id)
        request = build_okx_protection_order(
            position_id=position_id,
            symbol=symbol,
            quantity=quantity,
            amount=adapter._format_amount(client, symbol, abs(quantity)),
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
            margin_mode=_margin_mode(entry),
        )
        await self._place_protection(client, request)

    async def get_position_tpsl(
        self, instrument: Instrument, position_id: str
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        if not self._protection_profile(instrument):
            return await super().get_position_tpsl(instrument, position_id)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            return None
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        parsed = self.read_protection(owned, parse_okx_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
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
        current = self.read_protection(owned, parse_okx_protection_entry)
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

        await self._cancel_entries(client, owned)
        await self._await_cancelled(client, symbol=symbol, position_id=position_id)
        if flat or (remaining_take_profit is None and remaining_stop_loss is None):
            return
        assert entry is not None
        quantity = signed_position_quantity(entry)
        request = build_okx_protection_order(
            position_id=position_id,
            symbol=symbol,
            quantity=quantity,
            amount=adapter._format_amount(client, symbol, abs(quantity)),
            take_profit_price=self.protection_price(client, symbol, remaining_take_profit),
            stop_loss_price=self.protection_price(client, symbol, remaining_stop_loss),
            take_profit_basis=remaining_take_profit_basis,
            stop_loss_basis=remaining_stop_loss_basis,
            margin_mode=_margin_mode(entry),
        )
        await self._place_protection(client, request)

    # ------------------------------------------------------------------
    # Private lookups
    # ------------------------------------------------------------------

    def _inst_type(self) -> str:
        return self._adapter._config.profile_key.market_type.value.upper()

    def _protection_profile(self, instrument: Instrument) -> bool:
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

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        venue_id: str,
        *,
        hint: OrderHint | None,
        since: datetime | None = None,
    ) -> Mapping[str, object] | None:
        """Find one OKX order by client id, or prove every lookup found none."""
        adapter = self._adapter
        if hint is not None:
            for trigger in (hint.trigger, not hint.trigger):
                entry = await self._fetch_order_by_client_id(
                    client, venue_id, hint.symbol, trigger=trigger
                )
                if entry is not None:
                    adapter._order_hints[client_order_id] = OrderHint(
                        symbol=hint.symbol, trigger=trigger
                    )
                    return entry
        for trigger in (False, True):
            entries = await self._open_entries(client, trigger=trigger)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        since_ms = self._history_since_ms(since)
        for trigger in (False, True):
            entries = await self._closed_entries(client, trigger=trigger, since_ms=since_ms)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        for trigger in (False, True):
            entries = await self._canceled_entries(client, trigger=trigger, since_ms=since_ms)
            match = self._match_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        return None

    async def _fetch_order_by_client_id(
        self,
        client: Any,
        venue_id: str,
        symbol: str,
        *,
        trigger: bool,
    ) -> Mapping[str, object] | None:
        params: dict[str, object] = {"clientOrderId": venue_id}
        if trigger:
            params["trigger"] = True
        try:
            response = await self._adapter._call(
                "fetch_order",
                lambda: client.fetch_order(venue_id, symbol, params),
            )
        except OrderNotFoundError:
            return None
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT fetch_order did not return an order mapping")
        order_id = response.get("id")
        if not isinstance(order_id, str) or not order_id.strip():
            return None
        return response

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
                entry_client_order_id(entry, exchange_id="okx"),
                venue_id,
                exchange_id="okx",
            )
        ]
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError("OKX listing returned multiple orders for one client order id")
        match = matches[0]
        symbol = match.get("symbol")
        if isinstance(symbol, str) and symbol.strip():
            adapter._order_hints[client_order_id] = OrderHint(
                symbol=symbol, trigger=self.entry_is_trigger(match)
            )
        return match

    async def _open_entries(
        self,
        client: Any,
        *,
        trigger: bool,
    ) -> list[Mapping[str, object]]:
        """Read every open order page by page with the venue ordId cursor.

        OKX pages backward with ``after``; a full page that adds no new id, or
        one that cannot supply the next cursor, raises rather than returning a
        partial listing as complete.
        """
        label = "OKX trigger open orders" if trigger else "OKX open orders"
        entries: list[Mapping[str, object]] = []
        seen: set[object] = set()
        after: str | None = None
        for _ in range(MAX_PAGES):
            params: dict[str, object] = {"instType": self._inst_type()}
            if trigger:
                params["trigger"] = True
            if after is not None:
                params["after"] = after

            async def fetch_page(page_params: dict[str, object] = params) -> Any:
                return await client.fetch_open_orders(None, None, PAGE_SIZE, page_params)

            page = await self._adapter._call("fetch_open_orders", fetch_page)
            if not isinstance(page, (list, tuple)):
                raise PlatformError(f"CCXT {label} did not return a list")
            if not page:
                return entries
            added = 0
            last_id: object = None
            for entry in page:
                if not isinstance(entry, Mapping):
                    raise PlatformError(f"CCXT {label} returned a non mapping entry")
                identity = entry.get("id")
                key = identity if isinstance(identity, str) and identity else repr(entry)
                last_id = identity
                if key not in seen:
                    seen.add(key)
                    entries.append(entry)
                    added += 1
            if len(page) < PAGE_SIZE:
                return entries
            if added == 0:
                raise PlatformError(
                    f"CCXT {label} pagination made no progress; refusing a partial result"
                )
            if not isinstance(last_id, str) or not last_id.strip():
                raise PlatformError(f"CCXT {label} page has no id to continue from")
            after = last_id
        raise PlatformError(f"CCXT {label} exceeded {MAX_PAGES} pages; refusing a partial result")

    async def _position_entry(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> Mapping[str, object] | None:
        """Return the raw OKX position entry for *position_id*, or ``None``."""
        response = await self._adapter._call(
            "fetch_positions",
            lambda: client.fetch_positions(None, {"instType": self._inst_type()}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        matches = [
            entry
            for entry in response
            if isinstance(entry, Mapping)
            and entry.get("symbol") == symbol
            and entry.get("id") == position_id
        ]
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"OKX returned multiple positions for id {position_id!r} on {symbol}"
            )
        return matches[0]

    async def _paged_algo_entries(
        self,
        client: Any,
        *,
        symbol: str,
        ord_type: str,
    ) -> list[Mapping[str, object]]:
        """Read every pending OKX algo order of one type for *symbol*."""
        label = f"OKX {ord_type} algo orders"
        entries: list[Mapping[str, object]] = []
        seen: set[object] = set()
        after: str | None = None
        for _ in range(MAX_PAGES):
            params: dict[str, object] = {
                "instType": self._inst_type(),
                "trigger": True,
                "ordType": ord_type,
            }
            if after is not None:
                params["after"] = after

            async def fetch_page(page_params: dict[str, object] = params) -> Any:
                return await client.fetch_open_orders(symbol, None, PAGE_SIZE, page_params)

            page = await self._adapter._call("fetch_open_orders", fetch_page)
            if not isinstance(page, (list, tuple)):
                raise PlatformError(f"CCXT {label} did not return a list")
            if not page:
                return entries
            added = 0
            last_id: object = None
            for entry in page:
                if not isinstance(entry, Mapping):
                    raise PlatformError(f"CCXT {label} returned a non mapping entry")
                identity = entry.get("id")
                key = identity if isinstance(identity, str) and identity else repr(entry)
                last_id = identity
                if key not in seen:
                    seen.add(key)
                    entries.append(entry)
                    added += 1
            if len(page) < PAGE_SIZE:
                return entries
            if added == 0:
                raise PlatformError(
                    f"CCXT {label} pagination made no progress; refusing a partial result"
                )
            if not isinstance(last_id, str) or not last_id.strip():
                raise PlatformError(f"CCXT {label} page has no id to continue from")
            after = last_id
        raise PlatformError(f"CCXT {label} exceeded {MAX_PAGES} pages; refusing a partial result")

    async def _protection_entries(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> list[Mapping[str, object]]:
        """Return the adapter's pending protective orders for one position."""
        entries: list[Mapping[str, object]] = []
        for ord_type in ("conditional", "oco"):
            entries.extend(await self._paged_algo_entries(client, symbol=symbol, ord_type=ord_type))
        return [
            entry for entry in entries if is_okx_protection_entry(entry, position_id=position_id)
        ]

    async def _cancel_entries(
        self,
        client: Any,
        entries: list[Mapping[str, object]],
    ) -> None:
        """Cancel owned protective orders by their algo client order id."""
        for entry in entries:
            venue_id = entry_client_order_id(entry, exchange_id="okx")
            if not isinstance(venue_id, str) or not venue_id:
                raise PlatformError("OKX protective order has no algo client order id")
            symbol = entry.get("symbol")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("OKX protective order has no symbol")

            async def cancel_one(
                client_order_id: str = venue_id,
                market_symbol: str = symbol,
            ) -> Any:
                return await client.cancel_order(
                    client_order_id,
                    market_symbol,
                    {"trigger": True, "clientOrderId": client_order_id},
                )

            try:
                await self._adapter._call("cancel_order", cancel_one)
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
        await self._cancel_entries(client, owned)
        await self._await_cancelled(client, symbol=symbol, position_id=position_id)

    async def _place_protection(
        self,
        client: Any,
        request: OkxProtectionOrder,
    ) -> None:
        """Submit one protective algo order and reject a venue refusal."""
        response = await self._adapter._call(
            "place_order",
            lambda: client.create_order(
                request.symbol,
                request.order_type,
                request.side,
                request.amount,
                None,
                request.params,
            ),
        )
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT create_order response is not an order mapping")
        info = response.get("info")
        if isinstance(info, Mapping):
            s_code = info.get("sCode")
            if isinstance(s_code, str) and s_code and s_code != "0":
                detail = info.get("sMsg")
                raise InvalidOrderError(f"OKX rejected the protective order ({s_code}): {detail}")
        order_id = response.get("id")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("CCXT protective order response is missing an id")

    async def _closed_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        since_ms: int,
    ) -> list[Mapping[str, object]]:
        params: dict[str, object] = {
            "instType": self._inst_type(),
            "paginate": True,
            "maxEntriesPerRequest": _OKX_MAX_ENTRIES_PER_REQUEST,
        }
        if trigger:
            params["trigger"] = True
        response = await self._adapter._call(
            "fetch_closed_orders",
            lambda: client.fetch_closed_orders(None, since_ms, None, params),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_closed_orders did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT fetch_closed_orders returned a non mapping entry")
            entries.append(entry)
        return entries

    async def _canceled_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        since_ms: int,
    ) -> list[Mapping[str, object]]:
        params: dict[str, object] = {"instType": self._inst_type()}
        if trigger:
            params["trigger"] = True
            params["ordType"] = "trigger"
        response = await self._adapter._call(
            "fetch_canceled_orders",
            lambda: client.fetch_canceled_orders(None, since_ms, PAGE_SIZE, params),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_canceled_orders did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT fetch_canceled_orders returned a non mapping entry")
            entries.append(entry)
        return entries

    def _history_since_ms(self, reference: datetime | None) -> int:
        now = datetime.now(UTC)
        floor = now - _OKX_HISTORY_WINDOW
        if reference is not None:
            floor = max(floor, reference - timedelta(milliseconds=CLOSED_LOOKUP_MARGIN_MS))
        return max(0, int(floor.timestamp() * 1000))


def _margin_mode(entry: Mapping[str, object]) -> str | None:
    """Return the position's margin mode so the algo order matches it."""
    mode = entry.get("marginMode")
    if isinstance(mode, str) and mode.strip().lower() in ("cross", "isolated"):
        return mode.strip().lower()
    info = entry.get("info")
    if isinstance(info, Mapping):
        raw = info.get("mgnMode")
        if isinstance(raw, str) and raw.strip().lower() in ("cross", "isolated"):
            return raw.strip().lower()
    return None
