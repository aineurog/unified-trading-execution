"""Deribit linear swap behavior.

Deribit keeps regular and trigger orders in a single order space —
``stop_market``/``stop_limit``/``take_market``/``take_limit``/
``trailing_stop`` rest alongside plain orders with
``order_state="untriggered"`` — and reports no position id or open
timestamp, so the position leg id is synthesized from the unified symbol
(one way mode keeps exactly one signed position per instrument and a
direction flip yields a new leg id, detaching the protective legs placed
for the old side). The
client order id travels in the venue ``label`` field (up to 64 characters)
and the unified ``clientOrderId`` field is always ``None``, so every read
path resolves the id through ``info.label``. Position rows report ``size``
in quote units while ``size_currency`` carries the base amount, so position
entries are normalized before parsing. Protection is two owned reduce only
market on trigger legs (``stop_market``/``take_market``) placed through the
``stopLossPrice``/``takeProfitPrice`` order params with deterministic
``ute<hash>`` labels.

Verified on the venue testnet; see ``not_push/ccxt/DERIBIT_FINDINGS.md``.
"""

from __future__ import annotations

import asyncio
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
    is_same_client_order_id,
    to_deribit_client_order_id,
)
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    deribit_is_protection_id,
    deribit_protection_client_order_ids,
    deribit_trigger_basis,
    is_deribit_protection_entry,
    parse_deribit_protection_entry,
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
    OrderStatus,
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

_CLOSED_LOOKUP_MARGIN_MS = 3_600_000
_FILL_PAGE_LIMIT = 1000
_HISTORY_ROW_LIMIT = 1000
# ``get_order_state`` can lag a cancel by a moment on the testnet, so the
# cancel read back retries briefly before falling back to the listings.
_CANCEL_READBACK_ATTEMPTS = 3
_CANCEL_READBACK_DELAY_S = 0.5

# ``info.order_type`` values that make an entry a trigger or typed
# stop or take profit order rather than a plain limit or market order. The
# unified parse collapses every one of these to ``market`` or ``limit`` and
# drops the trigger fields, so the raw field is authoritative.
_TRIGGER_INFO_TYPES = frozenset(
    {
        "stop_market",
        "stop_limit",
        "take_market",
        "take_limit",
        "trailing_stop",
    }
)
_TRIGGER_LIMIT_TYPES = frozenset({"stop_limit", "take_limit"})


def _ms_datetime(value: object) -> datetime | None:
    """Convert a millisecond epoch timestamp to an aware UTC datetime."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return datetime.fromtimestamp(value / 1000, tz=UTC)


class DeribitLinearSwapBehavior(VenueBehavior):
    """Deribit USDC margined perpetual swaps on the venue testnet."""

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        return to_deribit_client_order_id(client_order_id)

    def apply_environment(self, client: Any) -> None:
        """Select the Deribit testnet through sandbox mode.

        ``set_sandbox_mode`` routes REST to ``test.deribit.com`` and WS to
        the testnet socket for both the DEMO and SANDBOX profile
        environments; there is no separate demo trading flag.
        """
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment not in (CcxtEnvironment.DEMO, CcxtEnvironment.SANDBOX):
            raise PlatformConnectionError(
                f"Deribit provides only a testnet environment, not {environment.value}"
            )
        client.set_sandbox_mode(True)

    def supports_position_stream(self) -> bool:
        """Deribit has no position channel; REST ``fetch_positions`` stays authoritative."""
        return False

    def prepare_markets(self, client: Any) -> None:
        """Strip the perpetual expiry sentinel from swap market entries.

        Deribit reports ``expiration_timestamp`` as the year 3000 sentinel
        on every perpetual, which CCXT copies into ``expiry``. The shared
        market rules require a swap to carry no expiry, so the field is
        cleared in place before any instrument resolution runs.
        """
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            return
        for market in markets.values():
            if not isinstance(market, dict):
                continue
            if market.get("type") == "swap":
                market["expiry"] = None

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
            self._order_entry(entry),
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="deribit",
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
            self._order_entry(entry),
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="deribit",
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
        return deribit_is_protection_id(entry_client_order_id(entry, exchange_id="deribit"))

    @staticmethod
    def _order_entry(entry: Mapping[str, object]) -> Mapping[str, object]:
        """Return *entry* patched with the trigger fields the unified parse drops.

        CCXT reads the trigger price from ``stop_price``, but Deribit reports
        ``trigger_price`` and collapses ``stop_*``/``take_*`` order types to
        ``market``/``limit``, so a trigger order would otherwise translate as
        a plain order. The patch restores the trigger price, the market or
        limit execution shape, and the reduce only flag from ``info``.
        """
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return entry
        patched = dict(entry)
        raw_type = info.get("order_type")
        if isinstance(raw_type, str) and raw_type in _TRIGGER_INFO_TYPES:
            patched["type"] = "limit" if raw_type in _TRIGGER_LIMIT_TYPES else "market"
            trigger_price = info.get("trigger_price")
            if trigger_price not in (None, ""):
                patched["triggerPrice"] = trigger_price
        reduce_only = info.get("reduce_only")
        if reduce_only is not None:
            patched["reduceOnly"] = reduce_only
        return patched

    @staticmethod
    def _normalize_trigger_record(
        order: OrderRecord | None, entry: Mapping[str, object]
    ) -> OrderRecord | None:
        """Report GTC for trigger orders resting until they fire."""
        if (
            order is not None
            and DeribitLinearSwapBehavior.entry_is_trigger_static(entry)
            and order.time_in_force is not TimeInForce.GTC
        ):
            return replace(order, time_in_force=TimeInForce.GTC)
        return order

    @staticmethod
    def entry_is_trigger_static(entry: Mapping[str, object]) -> bool:
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return False
        raw_state = info.get("order_state")
        if raw_state == "untriggered":
            return True
        raw_type = info.get("order_type")
        return isinstance(raw_type, str) and raw_type in _TRIGGER_INFO_TYPES

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry is a trigger or typed stop or take profit order."""
        return self.entry_is_trigger_static(entry)

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Return *position* with the synthesized symbol leg id.

        Deribit reports ``id=None`` and ``timestamp=None`` on every position
        row, so no venue identifier or open time exists to qualify a leg.
        One way mode keeps exactly one signed position per instrument, so
        the leg identity is the unified symbol scoped by direction: a
        direction flip yields a new id, which detaches the protection legs
        placed for the old side instead of leaving them attached to the
        flipped position.
        """
        if position.position_id is not None:
            return position
        symbol = entry.get("symbol")
        side = entry.get("side")
        if not isinstance(symbol, str) or not symbol.strip() or side not in ("long", "short"):
            return position
        return replace(position, position_id=f"{symbol.strip()}:{side}")

    async def fetch_position_entries(self, client: Any) -> object:
        """Return position rows normalized to base units and real sides.

        CCXT maps ``size`` — the quote unit notional — into ``contracts``
        and derives ``side`` from ``direction``, which reports ``"zero"``
        for flat instruments. Each row is rewritten with ``size_currency``
        (the base amount, falling back to ``delta``) and the ``buy``/``sell``
        direction; flat rows are dropped here rather than parsed.
        """
        adapter = self._adapter

        def fetch_positions() -> Any:
            return client.fetch_positions()

        response = await adapter._call("fetch_positions", fetch_positions)
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT fetch_positions returned a non mapping entry")
            normalized = self._normalized_position_entry(entry)
            if normalized is not None:
                entries.append(normalized)
        return entries

    @staticmethod
    def _normalized_position_entry(entry: Mapping[str, object]) -> Mapping[str, object] | None:
        """Return one position row in unified units, or ``None`` when flat."""
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return entry
        direction = info.get("direction")
        if direction == "zero":
            return None
        if direction not in ("buy", "sell"):
            return None
        amount = _decimal_or_none(info.get("size_currency"))
        if amount is None or amount == 0:
            delta = _decimal_or_none(info.get("delta"))
            amount = abs(delta) if delta is not None else Decimal("0")
        amount = abs(amount)
        if amount <= 0:
            return None
        patched = dict(entry)
        patched["contracts"] = format(amount, "f")
        patched["side"] = "long" if direction == "buy" else "short"
        return patched

    # ------------------------------------------------------------------
    # Balance normalization
    # ------------------------------------------------------------------

    def normalize_balance_response(self, response: Mapping[str, object]) -> Mapping[str, object]:
        """Rebuild the unified balance maps from the raw account summaries.

        CCXT reports ``free=available_funds``, ``used=maintenance_margin``,
        and ``total=equity``, which never satisfies ``free + used == total``
        because equity carries unrealized PnL. The maps are rebuilt on a
        margin basis instead: ``free`` is ``available_funds`` and ``used`` is
        the margin the venue actually commits — ``initial_margin`` plus
        ``open_orders_margin`` plus ``locked_balance`` — so ``total`` is the
        wallet balance excluding unrealized PnL.
        """
        info = response.get("info")
        rows = _summary_rows(info)
        if not rows:
            return response
        free: dict[str, object] = {}
        used: dict[str, object] = {}
        total: dict[str, object] = {}
        for row in rows:
            currency = row.get("currency")
            if not isinstance(currency, str) or not currency.strip():
                continue
            available = _decimal_or_none(row.get("available_funds"))
            if available is None:
                continue
            locked = _margin_used(row)
            key = currency.strip()
            free[key] = format(available, "f")
            used[key] = format(locked, "f")
            total[key] = format(available + locked, "f")
        if not total:
            return response
        normalized = dict(response)
        normalized["free"] = free
        normalized["used"] = used
        normalized["total"] = total
        return normalized

    def normalize_balance_entry(self, entry: Mapping[str, object]) -> Mapping[str, object]:
        """Normalize one streamed ``user.portfolio`` push into balance maps.

        Each push carries the raw summary row of the currency that changed in
        ``info`` plus the accumulated per currency accounts. Only the pushed
        currency is emitted — the snapshot is partial by design and the other
        currencies are not re-reported. The same margin basis math as the
        REST normalization applies.
        """
        info = entry.get("info")
        row = info if isinstance(info, Mapping) else None
        currency = row.get("currency") if row is not None else None
        available = _decimal_or_none(row.get("available_funds")) if row is not None else None
        if (
            row is None
            or not isinstance(currency, str)
            or not currency.strip()
            or available is None
        ):
            return {"free": {}, "used": {}, "total": {}}
        locked = _margin_used(row)
        key = currency.strip()
        return {
            "free": {key: format(available, "f")},
            "used": {key: format(locked, "f")},
            "total": {key: format(available + locked, "f")},
        }

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        adapter = self._adapter
        venue_id = to_deribit_client_order_id(client_order_id)
        hint = adapter._order_hints.get(client_order_id)
        platform_id = adapter._order_refs.get(client_order_id)
        entry = await self._find_entry(
            client,
            client_order_id,
            venue_id,
            hint=hint,
        )
        if entry is None:
            if hint is not None and hint.trigger and platform_id:
                # A cancelled untriggered trigger is absent from both
                # listings; the trigger order log still resolves it, so a
                # repeated cancel returns the terminal state.
                resolved = await self._find_trigger_history_order(
                    client, client_order_id, platform_id
                )
                if resolved is not None:
                    return resolved
            raise OrderNotFoundError(client_order_id)
        current = self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )
        if current.status is OrderStatus.CANCELLED:
            return current
        symbol = entry.get("symbol")
        order_id = entry.get("id")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("Deribit order lookup returned no symbol")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("Deribit order lookup returned no order id")
        trigger_order = self.entry_is_trigger(entry)
        await adapter._call(
            "cancel_order",
            lambda: client.cancel_order(order_id, symbol, {}),
        )
        # Cancelled orders stay visible in the order state endpoint, so the
        # client id refs are kept. The read back retries briefly because the
        # state endpoint can lag a cancel by a moment.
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
            entry = await self._find_entry(client, client_order_id, venue_id, hint=hint)
            if entry is not None:
                result = self.parse_order_result(
                    entry,
                    client_order_id=client_order_id,
                    fallback_time=datetime.now(UTC),
                )
        if result is None and trigger_order:
            # An untriggered trigger cancel is absent from ``get_order_state``
            # and the order history listings; the trigger order log is the
            # only surface that reports its terminal state.
            result = await self._find_trigger_history_order(client, client_order_id, order_id)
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
        """Read one order through ``fetch_order``, verifying the echoed label."""
        try:
            response = await self._adapter._call(
                "fetch_order",
                lambda: client.fetch_order(order_id, symbol),
            )
        except OrderNotFoundError:
            return None
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT fetch_order did not return an order mapping")
        echoed = entry_client_order_id(response, exchange_id="deribit")
        if echoed is not None and not is_same_client_order_id(
            echoed, venue_id, exchange_id="deribit"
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
        venue_id = to_deribit_client_order_id(client_order_id)
        hint = adapter._order_hints.get(client_order_id)
        platform_id = adapter._order_refs.get(client_order_id)
        if hint is not None and platform_id:
            # ``get_order_state`` serves every lifecycle state, including
            # cancelled orders, so prefer it whenever the session still knows
            # the venue id and symbol.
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
            if hint is not None and hint.trigger and platform_id:
                return await self._find_trigger_history_order(client, client_order_id, platform_id)
            return None
        return self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through the Deribit order listings."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_deribit_client_order_id(context.client_order_id)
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
            detail="Deribit open and history lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a snapshot only when the echoed label matches."""
        adapter = self._adapter
        client = adapter._require_client()
        venue_id = to_deribit_client_order_id(context.client_order_id)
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
        echoed = entry_client_order_id(entry, exchange_id="deribit")
        if echoed is not None and not is_same_client_order_id(
            echoed, venue_id, exchange_id="deribit"
        ):
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id="deribit"
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return every open order across the account's settle currencies."""
        return await self._open_entries(client)

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch fills from ``get_user_trades_by_instrument`` per candidate symbol.

        Trade rows carry ``trade_id``, ``order_id``, and the fee pair but no
        client id, so fills join to orders through the venue order id map
        built from open orders and, when needed, order history. Fills are
        read per candidate symbol — submission hints, open orders, and open
        positions — because the venue scopes the trades endpoint by
        instrument or currency.
        """
        adapter = self._adapter
        client = adapter._require_client()
        if since is not None and since.tzinfo is None:
            raise ValueError("since must be timezone aware (UTC)")
        since_ms = (
            None
            if since is None
            else max(0, int(since.timestamp() * 1000) - FILL_LOOKBACK_MARGIN_MS)
        )
        open_entries = await self.fetch_open_entries(client)
        symbols = await self._trade_symbols(open_entries)
        history_entries: list[Mapping[str, object]] | None = None
        if not symbols:
            # Flat book on a fresh session: an order that fired while the
            # engine was down leaves no hints, orders, or positions, but the
            # finished orders are still listed — their symbols scope the
            # fill query.
            history_entries = await self._history_entries(client, since_ms=since_ms)
            symbols = sorted(
                {
                    symbol
                    for entry in history_entries
                    if isinstance((symbol := entry.get("symbol")), str) and symbol.strip()
                }
            )
        trades = await self._fetch_trade_rows(client, symbols=symbols, since_ms=since_ms)
        if not trades:
            return {}

        id_map = {platform_id: cid for cid, platform_id in adapter._order_refs.items()}
        id_map.update(order_id_client_map(open_entries, exchange_id="deribit"))
        unresolved = any(
            trade_client_order_id(trade, exchange_id="deribit") is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved:
            if history_entries is None:
                history_entries = await self._history_entries(client, since_ms=since_ms)
            id_map.update(order_id_client_map(history_entries, exchange_id="deribit"))
        return adapter._translate_fills(client, trades, id_map)

    # ------------------------------------------------------------------
    # Private lookups
    # ------------------------------------------------------------------

    @staticmethod
    def _history_since_ms(reference: datetime | None) -> int | None:
        if reference is None:
            return None
        return max(0, int(reference.timestamp() * 1000) - _CLOSED_LOOKUP_MARGIN_MS)

    def _settle_currencies(self, client: Any) -> list[str]:
        """Return the settlement currencies of the linear swap markets."""
        markets = getattr(client, "markets", None)
        currencies: set[str] = set()
        if isinstance(markets, Mapping):
            for market in markets.values():
                if not isinstance(market, Mapping):
                    continue
                if market.get("type") != "swap" or market.get("linear") is not True:
                    continue
                settle = market.get("settle")
                if isinstance(settle, str) and settle.strip():
                    currencies.add(settle.strip().upper())
        return sorted(currencies)

    @staticmethod
    def _response_rows(response: object, operation: str) -> list[Mapping[str, object]]:
        """Unwrap a raw implicit endpoint payload into its row list."""
        data = response.get("result") if isinstance(response, Mapping) else response
        if isinstance(data, Mapping):
            rows_data = next(
                (
                    data[key]
                    for key in ("orders", "result", "trades", "data")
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

    async def _open_entries(
        self,
        client: Any,
        *,
        symbol: str | None = None,
    ) -> list[Mapping[str, object]]:
        """Read the open order space.

        A symbol scopes the read to one instrument; without one the venue's
        ``get_open_orders_by_currency`` endpoint is read per settlement
        currency because the unified ``fetch_open_orders`` cannot pick a
        currency on its own.
        """
        adapter = self._adapter
        if symbol is not None:
            response = await adapter._call(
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

        entries = []
        for currency in self._settle_currencies(client):

            async def fetch_currency_rows(c: str = currency) -> Any:
                return await client.private_get_get_open_orders_by_currency({"currency": c})

            response = await adapter._call("fetch_open_orders", fetch_currency_rows)
            rows = self._response_rows(response, "fetch_open_orders")
            parsed = client.parse_orders(rows)
            for entry in parsed:
                if isinstance(entry, Mapping):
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

        ``get_order_history_by_instrument``/``_by_currency`` serve every
        terminal state with the ``label`` echo intact. Trigger orders that
        fired settle in place under their own order id, and an untriggered
        cancel is listed only with ``include_unfilled`` — both are covered
        here. ``get_order_state`` does not serve cancelled untriggered
        trigger orders, so the listing is the authoritative read back.
        """
        adapter = self._adapter
        if symbol is not None:
            market_id = self._market_id(client, symbol)
            if market_id is None:
                return []

            async def fetch_instrument_history() -> Any:
                return await client.private_get_get_order_history_by_instrument(
                    {
                        "instrument_name": market_id,
                        "count": _HISTORY_ROW_LIMIT,
                        "include_unfilled": True,
                    }
                )

            response = await adapter._call("fetch_order_history", fetch_instrument_history)
            rows = self._response_rows(response, "fetch_order_history")
            parsed = client.parse_orders(rows, None, since_ms, None)
            return [entry for entry in parsed if isinstance(entry, Mapping)]

        entries: list[Mapping[str, object]] = []
        for currency in self._settle_currencies(client):

            async def fetch_currency_history(c: str = currency) -> Any:
                return await client.private_get_get_order_history_by_currency(
                    {"currency": c, "count": _HISTORY_ROW_LIMIT, "include_unfilled": True}
                )

            response = await adapter._call("fetch_order_history", fetch_currency_history)
            rows = self._response_rows(response, "fetch_order_history")
            parsed = client.parse_orders(rows, None, since_ms, None)
            for entry in parsed:
                if isinstance(entry, Mapping):
                    entries.append(entry)
        return entries

    async def _trigger_history_rows(
        self,
        client: Any,
    ) -> list[Mapping[str, object]]:
        """Read the trigger order log across the account's settle currencies.

        ``get_order_state`` and the order history listings never serve a
        cancelled untriggered trigger order; ``get_trigger_order_history``
        is the only read surface for it. Rows carry no ``label`` echo, so
        lookups match ``trigger_order_id`` — the full venue order id —
        against the platform id recorded at placement. The
        ``instrument_name`` filter is not used: the venue spells
        instruments ``BTC_USDC-PERPETUAL`` and a mismatched filter silently
        returns an empty log.
        """
        adapter = self._adapter
        rows: list[Mapping[str, object]] = []
        for currency in self._settle_currencies(client):
            params: dict[str, object] = {"currency": currency, "count": _HISTORY_ROW_LIMIT}

            async def fetch_trigger_history(p: dict[str, object] = params) -> Any:
                return await client.private_get_get_trigger_order_history(p)

            response = await adapter._call("fetch_order_history", fetch_trigger_history)
            data = response.get("result") if isinstance(response, Mapping) else response
            entries = data.get("entries") if isinstance(data, Mapping) else data
            if not isinstance(entries, (list, tuple)):
                raise PlatformError("CCXT fetch_order_history did not return trigger entries")
            for row in entries:
                if not isinstance(row, Mapping):
                    raise PlatformError("CCXT fetch_order_history returned a non mapping entry")
                rows.append(row)
        return rows

    async def _find_trigger_history_order(
        self,
        client: Any,
        client_order_id: str,
        platform_id: str,
    ) -> OrderResult | None:
        """Resolve a terminal trigger order through the trigger order log.

        ``trigger_order_id`` repeats across lifecycle events, so the row
        with the latest ``timestamp`` wins. ``triggered`` rows are skipped
        because the spawned order owns the lifecycle from there;
        ``cancelled`` and ``rejected`` rows are terminal for the trigger
        itself. The log carries no ``label``, so matching is by venue order
        id only.
        """
        best: tuple[int, OrderStatus, Mapping[str, object]] | None = None
        for row in await self._trigger_history_rows(client):
            trigger_order_id = row.get("trigger_order_id")
            state = row.get("order_state")
            if (
                not isinstance(trigger_order_id, str)
                or trigger_order_id != platform_id
                or not isinstance(state, str)
            ):
                continue
            base_state = state.split(":", 1)[0].strip().lower()
            status = (
                OrderStatus.CANCELLED
                if base_state == "cancelled"
                else OrderStatus.REJECTED
                if base_state == "rejected"
                else None
            )
            if status is None:
                continue
            timestamp = row.get("timestamp")
            ts = timestamp if isinstance(timestamp, int) and not isinstance(timestamp, bool) else 0
            if best is None or ts >= best[0]:
                best = (ts, status, row)
        if best is None:
            return None
        _, status, row = best
        # ``timestamp`` is the event time; ``last_update_timestamp`` still
        # holds the creation time on cancel rows.
        created_at = (
            _ms_datetime(row.get("last_update_timestamp"))
            or _ms_datetime(row.get("timestamp"))
            or datetime.now(UTC)
        )
        updated_at = _ms_datetime(row.get("timestamp")) or created_at
        return OrderResult(
            client_order_id=client_order_id,
            platform_order_id=platform_id,
            status=status,
            filled_quantity=Decimal(0),
            average_fill_price=None,
            created_at=created_at,
            updated_at=updated_at,
        )

    @staticmethod
    def _market_id(client: Any, symbol: str) -> str | None:
        """Return the venue market id for one unified symbol."""
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            return None
        market = markets.get(symbol)
        if not isinstance(market, Mapping):
            return None
        market_id = market.get("id")
        return market_id if isinstance(market_id, str) and market_id.strip() else None

    async def _trade_symbols(
        self,
        open_entries: list[Mapping[str, object]],
    ) -> list[str]:
        """Return the unified symbols that can carry Deribit fills.

        Fills are queried per instrument, so the candidate set is the union
        of symbols seen at submission, symbols with open orders, and symbols
        with an open position leg.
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

    async def _fetch_trade_rows(
        self,
        client: Any,
        *,
        symbols: list[str],
        since_ms: int | None,
    ) -> list[Mapping[str, object]]:
        """Page the venue trade ledger into unified shaped trade entries.

        ``fetch_my_trades`` per instrument returns ``trade_id`` as ``id``,
        ``order_id`` as ``order``, and the fee pair from ``fee``/
        ``fee_currency``; the rows carry no client id and join through the
        order id map instead.
        """
        adapter = self._adapter
        rows: list[Mapping[str, object]] = []
        for symbol in symbols:

            async def fetch_trades(market_symbol: str = symbol) -> Any:
                return await client.fetch_my_trades(market_symbol, since_ms, _FILL_PAGE_LIMIT)

            response = await adapter._call("fetch_my_trades", fetch_trades)
            if not isinstance(response, (list, tuple)):
                raise PlatformError("CCXT fetch_my_trades did not return a list")
            for entry in response:
                if not isinstance(entry, Mapping):
                    raise PlatformError("CCXT fetch_my_trades returned a non mapping entry")
                rows.append(entry)
        if since_ms is not None:
            rows = [row for row in rows if _fill_is_recent(row, since_ms)]
        return rows

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        venue_id: str,
        *,
        hint: OrderHint | None,
        since: datetime | None = None,
    ) -> Mapping[str, object] | None:
        """Find one order by client id across the Deribit order spaces.

        Open orders are checked first — they include untriggered trigger
        orders — then finished history; both listings are scanned and matched
        on the echoed ``label``.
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
                entry_client_order_id(entry, exchange_id="deribit"),
                venue_id,
                exchange_id="deribit",
            )
        ]
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError("Deribit listing returned multiple orders for one client order id")
        match = matches[0]
        symbol = match.get("symbol")
        if isinstance(symbol, str) and symbol.strip():
            adapter._order_hints[client_order_id] = OrderHint(
                symbol=symbol, trigger=self.entry_is_trigger(match)
            )
        return match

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
        """Set or reprice protection on one Deribit net position.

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
        current = self.read_protection(owned, parse_deribit_protection_entry)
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
        parsed = self.read_protection(owned, parse_deribit_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on one Deribit net position.

        Only the named sides are removed; the kept side is placed again while
        the position stays open. A flat position cancels every owned order
        and places nothing again.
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
        current = self.read_protection(owned, parse_deribit_protection_entry)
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
    # Protection helpers
    # ------------------------------------------------------------------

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
        """Return the normalized position entry for *position_id*, or ``None``.

        The synthesized leg id is ``<symbol>:<side>``, so the match is on the
        unified symbol plus the direction that id encodes — one way mode
        keeps exactly one row per instrument.
        """
        response = await self.fetch_position_entries(client)
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        matches = [
            entry
            for entry in response
            if isinstance(entry, Mapping)
            and entry.get("symbol") == symbol
            and _position_id_for_entry(entry) == position_id
        ]
        if not matches:
            return None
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
            and is_deribit_protection_entry(entry, position_id=position_id)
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
                raise PlatformError("Deribit protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("Deribit protective order has no symbol")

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

        Each leg is a reduce only market on trigger order; the venue derives
        the protective side from the order direction — a sell ``stop_market``
        protects a long below market and a sell ``take_market`` protects it
        above market, mirrored for shorts.
        """
        if take_profit_price is None and stop_loss_price is None:
            return
        if quantity == 0:
            raise PlatformError("a protective order needs a non zero position quantity")
        adapter = self._adapter
        amount = adapter._format_amount(client, symbol, abs(quantity))
        side = "sell" if quantity > 0 else "buy"
        take_profit_id, stop_loss_id = deribit_protection_client_order_ids(
            position_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_type=self._trigger_text(take_profit_basis),
            stop_loss_type=self._trigger_text(stop_loss_basis),
        )
        legs = (
            ("takeProfitPrice", take_profit_price, take_profit_id, take_profit_basis),
            ("stopLossPrice", stop_loss_price, stop_loss_id, stop_loss_basis),
        )
        for alias, leg_price, leg_id, leg_basis in legs:
            if leg_price is None or leg_id is None:
                continue
            params: dict[str, object] = {
                "label": leg_id,
                alias: leg_price,
                "reduceOnly": True,
            }
            trigger = deribit_trigger_basis(leg_basis)
            if trigger is not None:
                params["trigger"] = trigger

            async def place(
                p: dict[str, object] = params,
            ) -> Any:
                return await client.create_order(symbol, "market", side, amount, None, p)

            response = await adapter._call("place_order", place)
            if not isinstance(response, Mapping) or not response.get("id"):
                raise PlatformError("CCXT create_order response placed no protective order")

    @staticmethod
    def _trigger_text(basis: TrailingBasis | None) -> str | None:
        """Return the venue ``trigger`` text hashed into a protection id."""
        if basis is None:
            return None
        return deribit_trigger_basis(basis)


def _position_id_for_entry(entry: Mapping[str, object]) -> str | None:
    """Return the synthesized position id one normalized entry carries."""
    symbol = entry.get("symbol")
    side = entry.get("side")
    if not isinstance(symbol, str) or not symbol.strip() or side not in ("long", "short"):
        return None
    return f"{symbol.strip()}:{side}"


def _decimal_or_none(value: object) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        return as_decimal(value, field="balance")
    except ValueError:
        return None


def _margin_used(row: Mapping[str, object]) -> Decimal:
    """Return the margin a summary row commits: initial plus open order plus locked."""
    used = Decimal("0")
    for key in ("initial_margin", "open_orders_margin", "locked_balance"):
        parsed = _decimal_or_none(row.get(key))
        if parsed is not None and parsed > 0:
            used += parsed
    return used


def _summary_rows(info: object) -> list[Mapping[str, object]]:
    """Return the account summary rows inside a ``fetch_balance`` ``info`` payload."""
    if not isinstance(info, Mapping):
        return []
    summaries = info.get("summaries")
    if isinstance(summaries, list):
        return [row for row in summaries if isinstance(row, Mapping)]
    if isinstance(info.get("currency"), str):
        return [info]
    return []


def _fill_is_recent(entry: Mapping[str, object], since_ms: int) -> bool:
    """Whether a trade row is inside the requested window."""
    timestamp = entry.get("timestamp")
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)):
        return True
    return timestamp >= since_ms
