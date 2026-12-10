"""BingX linear swap behavior.

BingX keeps regular and trigger orders in a single order space — no
Gate-style ``price_orders`` split — and reports a real ``positionId`` on
every position, so no leg identity is derived. A resting trigger fires into
a spawned child order that inherits the client order id and carries a
``triggerOrderId`` backlink; ``fetch_order`` on the parent resolves to the
child, exactly like Gate. Position protection is two owned reduce-only
trigger legs (``STOP_MARKET``/``TAKE_PROFIT_MARKET``) placed through the
position-bound ``stopLossPrice``/``takeProfitPrice`` order params with
deterministic ``ute<hash>`` client ids.

Verified on the demo environment; see ``not_push/ccxt/BINGX_FINDINGS.md``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from unified_trading_execution.adapter import (
    Adapter,
    PositionProtectionCapability,
)
from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import (
    entry_client_order_id,
    from_bingx_client_order_id,
    is_same_client_order_id,
    to_bingx_client_order_id,
)
from unified_trading_execution.ccxt.positions import parse_position
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    bingx_is_protection_id,
    bingx_protection_client_order_ids,
    bingx_working_type,
    is_bingx_protection_entry,
    parse_bingx_protection_entry,
)
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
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
    FillRecord,
    OrderRecord,
    OrderRecoveryContext,
    OrderResolution,
    OrderResolutionKind,
    OrderResult,
    PlatformOrderSnapshot,
    TpSlAttachment,
)
from unified_trading_execution.types.position import Position

logger = logging.getLogger(__name__)

_CLOSED_LOOKUP_MARGIN_MS = 3_600_000
_FILL_PAGE_LIMIT = 100
_HISTORY_PAGE_LIMIT = 200
# ``fetch_order`` answers 109421 transiently right after a cancel and on
# every filled order, so the cancel read-back retries briefly before
# falling back to the order listings.
_CANCEL_READBACK_ATTEMPTS = 4
_CANCEL_READBACK_DELAY_S = 1.0

# ``info.type`` values that make an entry a trigger or typed stop/take-profit
# order rather than a plain limit or market order. The venue derives the type
# itself; the unified parse collapses every one of these to ``market`` or
# ``limit``, so the raw field is authoritative.
_TRIGGER_INFO_TYPES = frozenset(
    {
        "TRIGGER_MARKET",
        "TRIGGER_LIMIT",
        "STOP_MARKET",
        "STOP",
        "TAKE_PROFIT_MARKET",
        "TAKE_PROFIT",
        "TRAILING_STOP_MARKET",
    }
)


class BingXLinearSwapBehavior(VenueBehavior):
    """BingX USDT-margined perpetual swaps (demo margin currency is VST)."""

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        return to_bingx_client_order_id(client_order_id)

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def apply_environment(self, client: Any) -> None:
        """Select the BingX demo environment through sandbox mode.

        BingX's only non-live endpoint set is the demo host
        (``open-api-vst``), reached with ``set_sandbox_mode`` for both the
        DEMO and SANDBOX profile environments; there is no separate
        demo-trading flag.
        """
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment not in (CcxtEnvironment.DEMO, CcxtEnvironment.SANDBOX):
            raise PlatformConnectionError(
                f"BingX provides only a demo environment, not {environment.value}"
            )
        client.set_sandbox_mode(True)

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
        if self._is_protection_leg(entry):
            return None
        order = translate_open_order(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="bingx",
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
        if self._is_protection_leg(entry):
            return None
        order = order_from_stream(
            entry,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="bingx",
        )
        return self._normalize_trigger_record(order, entry)

    @staticmethod
    def _is_protection_leg(entry: Mapping[str, object]) -> bool:
        """Whether *entry* carries one of the adapter's owned leg ids.

        Protection ownership is positional — the id embeds the hash of the
        position it protects — so a leg cannot be matched to a position
        without knowing it. User client ids are UUIDs sent as 32 hex
        characters and can never carry the ``ute<hash>`` shape, so the id
        pattern alone identifies a leg in the translate hooks.
        """
        return bingx_is_protection_id(entry_client_order_id(entry, exchange_id="bingx"))

    def _normalize_trigger_record(
        self, order: OrderRecord | None, entry: Mapping[str, object]
    ) -> OrderRecord | None:
        """Report GTC for trigger orders, whose child executes at market."""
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

        The positions channel pushes deltas only — no positionId, no
        subscribe-time snapshot — so every row parses to ``position_id=None``
        and the deduplicator drops it rather than guessing. REST
        ``fetch_positions`` stays authoritative. Verified against raw
        ``positions`` payloads on demo.
        """
        return parse_position(entry, instrument=instrument, fallback_time=fallback_time)

    def translate_stream_fill(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        client_order_id: str,
    ) -> FillRecord:
        """Translate one streamed trade, synthesizing the missing trade id.

        The ``my_trades`` channel pushes no venue trade id — the payload
        carries only the order id, side, timestamp, price, and quantity —
        so a deterministic composite id is derived for dedup and REST join
        stability. Identical re-pushes of one execution collapse to the same
        id; two same-millisecond fills on one order at the same price and
        quantity would collide, which the venue's own trade ledger does not
        distinguish either.
        """
        if entry.get("id"):
            return super().translate_stream_fill(
                entry, instrument=instrument, client_order_id=client_order_id
            )
        info = entry.get("info")
        if isinstance(info, Mapping):
            parts = [
                info.get("i") or info.get("orderId"),
                info.get("S"),
                info.get("T") or entry.get("timestamp"),
                info.get("p") or entry.get("price"),
                info.get("q") or entry.get("amount"),
            ]
            fill_id = "-".join(str(part) for part in parts if part not in (None, ""))
            if fill_id:
                patched = dict(entry)
                patched["id"] = f"bingx-{fill_id}"
                return super().translate_stream_fill(
                    patched, instrument=instrument, client_order_id=client_order_id
                )
        return super().translate_stream_fill(
            entry, instrument=instrument, client_order_id=client_order_id
        )

    def normalize_balance_entry(self, entry: Mapping[str, object]) -> Mapping[str, object]:
        """Normalize one streamed balance row into free/used/total maps.

        The balance channel pushes ``{a, wb, cw, bc}`` rows on balance
        mutations: ``wb`` is the wallet balance, ``cw`` the available margin
        (which drops while position margin is in use), and ``bc`` a bonus
        credit already inside ``wb``. ``a`` is labeled ``"USDT"`` even on the
        VST demo wallet — it names the USDT-margined contract wallet, not the
        margin asset — so on non-live environments the currency is pinned to
        VST, the only margin currency the demo serves.
        """
        info = entry.get("info")
        rows = info if isinstance(info, list) else ([info] if isinstance(info, Mapping) else [])
        free: dict[str, object] = {}
        used: dict[str, object] = {}
        total: dict[str, object] = {}
        currency = "VST" if self._adapter._config.environment is not CcxtEnvironment.LIVE else None
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            wallet = _decimal_or_none(row.get("wb"))
            available = _decimal_or_none(row.get("cw"))
            if wallet is None or available is None:
                continue
            code = currency or row.get("a")
            if not isinstance(code, str) or not code.strip():
                continue
            locked = wallet - available
            if locked < 0:
                locked = Decimal("0")
            free[code] = format(available, "f")
            used[code] = format(locked, "f")
            total[code] = format(wallet, "f")
        return {"free": free, "used": used, "total": total}

    def normalize_balance_response(self, response: Mapping[str, object]) -> Mapping[str, object]:
        """Normalize the BingX balance response into the free/used/total invariant.

        Two venue quirks are corrected here:

        - CCXT's unified ``fetch_balance`` reports the VST-margined demo
          contract wallet a second time under ``USDT`` — the stream ``a``
          field and the unified currency key name the USDT-margined wallet
          label, but on demo that wallet holds VST. Live accounts margin in
          USDT, so the label is correct there and only the demo strip
          applies.
        - The venue's ``total`` (``balance``/wallet) includes unrealized
          PnL and bonus credit, so it never equals ``free + used``
          (``availableMargin + usedMargin``). ``parse_balances`` rejects
          that mismatch; like its own missing-``total`` fallback, ``total``
          is rebuilt as ``free + used`` — the margin-basis total, identical
          to what the stream normalization reports (``wb == cw + (wb - cw)``).
        """
        cleaned = dict(response)
        if self._adapter._config.environment is not CcxtEnvironment.LIVE:
            for key in ("free", "used", "total"):
                mapping = cleaned.get(key)
                if isinstance(mapping, dict):
                    cleaned[key] = {
                        code: value for code, value in mapping.items() if code != "USDT"
                    }
            cleaned.pop("USDT", None)

        def amounts(key: str) -> dict[str, Decimal]:
            mapping = cleaned.get(key)
            if not isinstance(mapping, dict):
                return {}
            result: dict[str, Decimal] = {}
            for code, value in mapping.items():
                if isinstance(code, str) and code.strip():
                    result[code] = _decimal_or_none(value) or Decimal("0")
            return result

        free_map = amounts("free")
        used_map = amounts("used")
        total_map = amounts("total")
        rebuilt = {
            code: free_map.get(code, Decimal("0")) + used_map.get(code, Decimal("0"))
            for code in set(free_map) | set(used_map) | set(total_map)
        }
        cleaned["total"] = {code: format(value, "f") for code, value in rebuilt.items()}
        return cleaned

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        adapter = self._adapter
        venue_id = to_bingx_client_order_id(client_order_id)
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
            raise PlatformError("BingX order lookup returned no symbol")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("BingX order lookup returned no order id")
        await adapter._call("cancel_order", lambda: client.cancel_order(order_id, symbol, {}))
        # Cancelled orders stay visible in every listing, so the client id
        # refs are kept (not popped). ``fetch_order`` answers 109421
        # transiently right after a cancel, so the direct read-back retries
        # briefly and then falls back to the order listings.
        result = None
        for attempt in range(_CANCEL_READBACK_ATTEMPTS):
            if attempt:
                await asyncio.sleep(_CANCEL_READBACK_DELAY_S)
            result = await self._fetch_order_direct(
                client,
                order_id=order_id,
                symbol=symbol,
                client_order_id=client_order_id,
                venue_id=venue_id,
            )
            if result is not None:
                break
        if result is None:
            hint = adapter._order_hints.get(client_order_id)
            entry = await self._find_entry(client, client_order_id, venue_id, hint=hint)
            if entry is not None:
                result = self.parse_order_result(
                    entry,
                    client_order_id=client_order_id,
                    fallback_time=datetime.now(UTC),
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
        client_order_id: str,
        venue_id: str,
    ) -> OrderResult | None:
        """Read one order through ``fetch_order``, verifying the echoed client id."""
        try:
            response = await self._adapter._call(
                "fetch_order",
                lambda: client.fetch_order(order_id, symbol),
            )
        except OrderNotFoundError:
            return None
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT fetch_order did not return an order mapping")
        echoed = entry_client_order_id(response, exchange_id="bingx")
        if echoed is not None and not is_same_client_order_id(
            echoed, venue_id, exchange_id="bingx"
        ):
            return None
        return self.parse_order_result(
            response,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_bingx_client_order_id(client_order_id)
        hint = adapter._order_hints.get(client_order_id)
        platform_id = adapter._order_refs.get(client_order_id)
        if hint is not None and platform_id:
            # The single-order endpoint serves every lifecycle state,
            # including cancelled orders, so prefer it whenever the session
            # still knows the venue id and symbol.
            direct = await self._fetch_order_direct(
                client,
                order_id=platform_id,
                symbol=hint.symbol,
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
        """Resolve an outstanding submission through the BingX order listings."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_bingx_client_order_id(context.client_order_id)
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
            detail="BingX open and history lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a snapshot only when the echoed client order id matches."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_bingx_client_order_id(context.client_order_id)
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
        echoed = entry_client_order_id(entry, exchange_id="bingx")
        if echoed is not None and not is_same_client_order_id(
            echoed, venue_id, exchange_id="bingx"
        ):
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id="bingx"
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return every open order; BingX serves one unpaginated space."""
        return await self._open_entries(client)

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch fills from ``trade/fillHistory`` and join them to orders.

        ``fetch_my_trades`` rows carry no trade id and no client order id, so
        the venue's own fill ledger is the reconciliation source: each row has
        ``tradeId``, ``orderId`` (the child order for a fired trigger), and
        ``clientOrderID``. Fills are read per candidate symbol — submission
        hints, open orders, and open positions — because the endpoint is
        contract scoped.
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
        history_entries: list[Mapping[str, object]] | None = None
        if not symbols:
            # Flat book on a fresh session: a trigger that fired while the
            # engine was down leaves no hints, orders, or positions, but the
            # finished orders are still listed — their symbols scope the
            # fill ledger query (same role as Gate's settle fallback).
            history_entries = await self._history_entries(client, since_ms=since_ms)
            symbols = sorted(
                {
                    symbol
                    for entry in history_entries
                    if isinstance((symbol := entry.get("symbol")), str) and symbol.strip()
                }
            )
        trades = await self._fetch_fill_rows(client, symbols=symbols, since_ms=since_ms)
        if not trades:
            return {}

        id_map = {platform_id: cid for cid, platform_id in adapter._order_refs.items()}
        id_map.update(order_id_client_map(open_entries, exchange_id="bingx"))
        unresolved = any(
            trade_client_order_id(trade, exchange_id="bingx") is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved:
            if history_entries is None:
                history_entries = await self._history_entries(client, since_ms=since_ms)
            id_map.update(order_id_client_map(history_entries, exchange_id="bingx"))
        return adapter._translate_fills(client, trades, id_map)

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry is a trigger or typed stop/take-profit order."""
        info = entry.get("info")
        if isinstance(info, Mapping):
            raw_type = info.get("type")
            if isinstance(raw_type, str) and raw_type.strip().upper() in _TRIGGER_INFO_TYPES:
                return True
            stop_price = info.get("stopPrice")
            if stop_price not in (None, "", 0, "0", 0.0):
                return True
        for key in ("triggerPrice", "stopLossPrice", "takeProfitPrice"):
            if entry.get(key) is not None:
                return True
        return False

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
        """Set or reprice protection on one BingX net position.

        Owned protective trigger orders are cancelled and confirmed gone
        before replacement. An unmentioned side keeps its price and trigger
        basis.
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
        current = self.read_protection(owned, parse_bingx_protection_entry)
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
        """Read protection from the owned trigger legs for one position."""
        if not self._protection_profile(instrument):
            return await super().get_position_tpsl(instrument, position_id)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            return None
        owned = await self._protection_entries(client, symbol=symbol, position_id=position_id)
        parsed = self.read_protection(owned, parse_bingx_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on one BingX net position.

        Only the named sides are removed; the kept side is re-placed while
        the position stays open. A flat position cancels every owned order
        and re-places nothing.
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
        current = self.read_protection(owned, parse_bingx_protection_entry)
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
        """Return the unified symbols that can carry BingX fills.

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

    async def _fetch_fill_rows(
        self,
        client: Any,
        *,
        symbols: list[str],
        since_ms: int | None,
    ) -> list[Mapping[str, object]]:
        """Page the venue fill ledger into unified-shaped trade entries.

        Each raw ``trade/fillHistory`` row is normalized to the fields
        ``translate_trade`` and the client-id join read: ``id`` from
        ``tradeId``, ``order`` from ``orderId``, ``amount``/``price`` from
        ``qty``/``price``, ``timestamp`` from ``filledTime``, the fee pair
        from ``commission``/``commissionAsset``, and ``clientOrderId`` from
        the capital-D ``clientOrderID`` field.
        """
        adapter = self._adapter
        markets_by_id = self._markets_by_id(client)
        rows: list[Mapping[str, object]] = []
        for symbol in symbols:
            venue_symbol = self._venue_market_id(client, symbol)
            if venue_symbol is None:
                continue
            params: dict[str, object] = {"symbol": venue_symbol, "limit": _FILL_PAGE_LIMIT}
            if since_ms is not None:
                params["startTime"] = since_ms

            async def fetch_rows(p: dict[str, object] = params) -> Any:
                return await client.swapV2PrivateGetTradeFillHistory(p)

            try:
                response = await adapter._call("fetch_fills", fetch_rows)
            except PlatformError:
                if since_ms is None:
                    raise
                # The demo endpoint may not honor ``startTime``; retry
                # unfiltered and narrow client side below.
                unfiltered = {"symbol": venue_symbol, "limit": _FILL_PAGE_LIMIT}

                async def fetch_unfiltered(p: dict[str, object] = unfiltered) -> Any:
                    return await client.swapV2PrivateGetTradeFillHistory(p)

                response = await adapter._call("fetch_fills", fetch_unfiltered)
            for row in self._response_rows(response, "fetch_fills"):
                entry = self._fill_entry(row, markets_by_id=markets_by_id)
                if entry is not None:
                    rows.append(entry)
        if since_ms is not None:
            rows = [row for row in rows if self._fill_is_recent(row, since_ms)]
        return rows

    @staticmethod
    def _response_rows(response: object, operation: str) -> list[Mapping[str, object]]:
        """Unwrap a raw implicit-endpoint payload into its row list.

        BingX wraps ledger rows as ``{"code": 0, "data": [...]}`` but some
        endpoints nest the list one level deeper (``data.orders`` or
        ``data.list``); a mapping ``data`` is searched for the first list it
        contains before giving up.
        """
        data = response.get("data") if isinstance(response, Mapping) else response
        if isinstance(data, Mapping):
            rows_data = next(
                (
                    data[key]
                    for key in ("orders", "list", "rows", "fills", "data")
                    if isinstance(data.get(key), (list, tuple))
                ),
                None,
            )
            if rows_data is None:
                list_values = [value for value in data.values() if isinstance(value, (list, tuple))]
                rows_data = list_values[0] if len(list_values) == 1 else None
            data = rows_data
        if not isinstance(data, (list, tuple)):
            raise PlatformError(f"CCXT {operation} did not return a list")
        rows: list[Mapping[str, object]] = []
        for row in data:
            if not isinstance(row, Mapping):
                raise PlatformError(f"CCXT {operation} returned a non mapping entry")
            rows.append(row)
        return rows

    @staticmethod
    def _fill_is_recent(entry: Mapping[str, object], since_ms: int) -> bool:
        """Whether a fill row is inside the requested window."""
        timestamp = entry.get("timestamp")
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
            return True
        return timestamp >= since_ms

    def _fill_entry(
        self,
        row: Mapping[str, object],
        *,
        markets_by_id: Mapping[str, str],
    ) -> Mapping[str, object] | None:
        """Return one fill-history row as a unified-shaped trade entry."""
        venue_symbol = row.get("symbol")
        symbol = markets_by_id.get(str(venue_symbol)) if isinstance(venue_symbol, str) else None
        if symbol is None:
            logger.warning("Skipping BingX fill for unmapped symbol %r", venue_symbol)
            return None
        trade_id = row.get("tradeId")
        order_id = row.get("orderId")
        filled_time = self._fill_timestamp_ms(row.get("filledTime"))
        if trade_id in (None, "") or order_id in (None, "") or filled_time is None:
            logger.warning("Skipping malformed BingX fill row: %s", row)
            return None
        entry: dict[str, object] = {
            "id": str(trade_id),
            "symbol": symbol,
            "order": str(order_id),
            "amount": row.get("qty"),
            "price": row.get("price"),
            "timestamp": filled_time,
            "fee": {
                "currency": row.get("commissionAsset"),
                "cost": row.get("commission"),
            },
            "info": dict(row),
        }
        client_order_id = row.get("clientOrderID")
        if isinstance(client_order_id, str) and client_order_id.strip():
            entry["clientOrderId"] = from_bingx_client_order_id(client_order_id.strip())
        return entry

    @staticmethod
    def _fill_timestamp_ms(value: object) -> int | None:
        """Return ``filledTime`` as epoch milliseconds.

        The fill ledger reports ``filledTime`` as an ISO-8601 string with an
        explicit offset (``2026-12-10T16:05:35.000+08:00``) rather than the
        epoch milliseconds other order endpoints use.
        """
        if isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            return int(value)
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            try:
                return int(float(text))
            except ValueError:
                pass
            try:
                parsed = datetime.fromisoformat(text)
            except ValueError:
                return None
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            return int(parsed.timestamp() * 1000)
        return None

    @staticmethod
    def _markets_by_id(client: Any) -> dict[str, str]:
        """Map venue market ids to unified symbols for fill row translation."""
        markets = getattr(client, "markets", None)
        mapping: dict[str, str] = {}
        if isinstance(markets, Mapping):
            for market in markets.values():
                if not isinstance(market, Mapping):
                    continue
                market_id = market.get("id")
                symbol = market.get("symbol")
                if isinstance(market_id, str) and isinstance(symbol, str):
                    mapping[market_id] = symbol
        return mapping

    @staticmethod
    def _venue_market_id(client: Any, symbol: str) -> str | None:
        """Return the venue market id for one unified symbol."""
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            return None
        market = markets.get(symbol)
        if not isinstance(market, Mapping):
            return None
        market_id = market.get("id")
        return market_id if isinstance(market_id, str) and market_id.strip() else None

    async def _open_entries(
        self,
        client: Any,
        *,
        symbol: str | None = None,
    ) -> list[Mapping[str, object]]:
        """Read the open order space; BingX serves it unpaginated."""
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(symbol, None, None),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT fetch_open_orders returned a non mapping entry")
            entries.append(entry)
        return entries

    async def _history_entries(
        self,
        client: Any,
        *,
        symbol: str | None = None,
        since_ms: int | None = None,
    ) -> list[Mapping[str, object]]:
        """Read finished orders (filled and cancelled share one space).

        ``fetch_orders`` (the v1 ``fullOrder`` listing) is used rather than
        ``fetch_closed_orders`` (v2 ``allOrders``): conformance showed the
        v2 listing omits filled market orders, while ``fullOrder`` returns
        every order state with the ``clientOrderID`` echo intact.
        """
        response = await self._adapter._call(
            "fetch_orders",
            lambda: client.fetch_orders(symbol, since_ms, _HISTORY_PAGE_LIMIT),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_orders did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT fetch_orders returned a non mapping entry")
            if since_ms is not None and not self._entry_is_recent(entry, since_ms):
                continue
            entries.append(entry)
        return entries

    @staticmethod
    def _entry_is_recent(entry: Mapping[str, object], since_ms: int) -> bool:
        """Whether a history entry is inside the closed-order window."""
        timestamp = entry.get("timestamp")
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
            return True
        return timestamp >= since_ms

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        venue_id: str,
        *,
        hint: OrderHint | None,
        since: datetime | None = None,
    ) -> Mapping[str, object] | None:
        """Find one order by client id across the single BingX order space.

        Open orders are checked first, then finished history; both listings
        are scanned and matched on the echoed ``clientOrderId``.
        """
        symbol = hint.symbol if hint is not None else None
        since_ms = self._history_since_ms(since)

        entries = await self._open_entries(client, symbol=symbol)
        match = self._match_entry(entries, client_order_id, venue_id)
        if match is not None:
            return match
        entries = await self._history_entries(client, symbol=symbol, since_ms=since_ms)
        return self._match_entry(entries, client_order_id, venue_id)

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
                entry_client_order_id(entry, exchange_id="bingx"),
                venue_id,
                exchange_id="bingx",
            )
        ]
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError("BingX listing returned multiple orders for one client order id")
        match = matches[0]
        symbol = match.get("symbol")
        if isinstance(symbol, str) and symbol.strip():
            adapter._order_hints[client_order_id] = OrderHint(
                symbol=symbol, trigger=self.entry_is_trigger(match)
            )
        return match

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
            position_entry_id = entry.get("id")
            if not isinstance(position_entry_id, str):
                info = entry.get("info")
                if isinstance(info, Mapping):
                    raw_id = info.get("positionId")
                    position_entry_id = str(raw_id) if raw_id is not None else None
            if position_entry_id == position_id:
                matches.append(entry)
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"BingX returned multiple positions for id {position_id!r} on {symbol}"
            )
        return matches[0]

    async def _protection_entries(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> list[Mapping[str, object]]:
        """Return the adapter's pending protective orders for one position."""
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(symbol, None, None),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        return [
            entry
            for entry in response
            if isinstance(entry, Mapping)
            and entry.get("symbol") == symbol
            and is_bingx_protection_entry(entry, position_id=position_id)
        ]

    async def _cancel_protection_entries(
        self,
        client: Any,
        entries: list[Mapping[str, object]],
    ) -> None:
        """Cancel owned protective trigger orders by venue order id."""
        adapter = self._adapter
        for entry in entries:
            order_id = entry.get("id")
            symbol = entry.get("symbol")
            if not isinstance(order_id, str) or not order_id.strip():
                raise PlatformError("BingX protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("BingX protective order has no symbol")

            async def cancel_one(
                venue_id: str = order_id,
                market_symbol: str = symbol,
            ) -> Any:
                return await client.cancel_order(venue_id, market_symbol, {})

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
        """Place the owned protective trigger orders for one position.

        Each leg is a reduce-only market-on-trigger order bound to the open
        position through ``stopLossPrice``/``takeProfitPrice``; the venue
        derives the protective side opposite the position.
        """
        if take_profit_price is None and stop_loss_price is None:
            return
        if quantity == 0:
            raise PlatformError("a protective order needs a non zero position quantity")
        adapter = self._adapter
        amount = adapter._format_amount(client, symbol, abs(quantity))
        side = "sell" if quantity > 0 else "buy"
        take_profit_id, stop_loss_id = bingx_protection_client_order_ids(
            position_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_type=self._working_type_text(take_profit_basis),
            stop_loss_type=self._working_type_text(stop_loss_basis),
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
            working_type = bingx_working_type(leg_basis)
            if working_type is not None:
                params["workingType"] = working_type

            async def place(
                p: dict[str, object] = params,
            ) -> Any:
                return await client.create_order(symbol, "market", side, amount, None, p)

            response = await adapter._call("place_order", place)
            if not isinstance(response, Mapping) or not response.get("id"):
                raise PlatformError("CCXT create_order response placed no protective order")

    @staticmethod
    def _working_type_text(basis: TrailingBasis | None) -> str | None:
        """Return the ``workingType`` text hashed into a protection id."""
        if basis is None:
            return None
        return bingx_working_type(basis)


def _decimal_or_none(value: object) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        return as_decimal(value, field="balance")
    except ValueError:
        return None
