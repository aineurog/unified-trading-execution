"""Nado linear swap behavior.

Nado is a perpetuals DEX on Ink Sepolia. Orders are EIP-712 wallet signed —
``api_key`` carries the ``0x`` private key and ``api_secret`` the wallet
address — and there are no API keys. ``set_sandbox_mode`` swaps every URL
group to the ``*.test.nado.xyz`` hosts; the profile environment is
``sandbox``.

The venue has no client order id field. The only client supplied value that
echoes is the integer ``id`` request id on the place order: it round trips
on open order rows (``info.id`` regular space, ``info.order.id`` trigger
space) but is absent from archive rows, so it cannot serve as a stable
identity across the order lifecycle. Records are therefore keyed by the
order digest — the venue id ccxt reports — which ``translate_open_order``
presents as ``ccxt-<digest>``; the behavior substitutes the session UUID
for digests it placed and re-keyed numeric request ids pass through the
codec so post-restart records stay self consistent. Regular orders also
send the hashed request id for venue side correlation; owned protection
legs send the same hash with the ``2**52`` flag, which is how trigger
space rows are recognized as ours after a restart.

Orders are limit only; a unified market order is an IOC limit at a worst
price bound 10% through the last price, inside the venue's 80-120% oracle
band. ``STOP``/``STOP_LIMIT`` map to trigger service orders
(``params.triggerPrice`` plus ``triggerDirection``); trigger orders live
in a separate service, are invisible to ``fetch_open_orders`` unless
``params={"trigger": True}``, cannot be read by ``fetch_order`` by digest,
and push nothing on the private order channel. Trigger listings accept the
full swap ``product_ids`` list in one signed call while regular open
orders are per product, so ``fetch_open_entries`` fans out over swap
markets for the book space and makes one call for the trigger space.

Position protection is owned reduce only trigger legs — one
``stopLossPrice`` or ``takeProfitPrice`` leg per side, since the venue
builds a single trigger per create call. Both legs trigger on the oracle
price, so the certified basis is mark. Stream ``order_update`` pushes are
sparse (digest, reason, fill quantities — no side or price), so streamed
orders are merged with details cached from create replies and REST
listings; ``fill`` events backlink ``order_digest`` and ``position_change``
events carry no position id, so position identity is synthesized as
``<symbol>:<side>`` like Deribit. There is no balance channel, so REST
``fetch_balance`` stays authoritative.

Verified on testnet; see ``not_push/ccxt/NADO_FINDINGS.md``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, cast

from unified_trading_execution.adapter import (
    Adapter,
    PositionProtectionCapability,
)
from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import (
    CcxtOrderRequest,
    to_nado_client_order_id,
)
from unified_trading_execution.ccxt.positions import parse_position
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    nado_is_protection_entry,
    nado_protection_client_order_ids,
    parse_nado_protection_entry,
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
    require_market_trigger,
    signed_position_quantity,
)
from unified_trading_execution.errors import (
    InvalidOrderError,
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
    UnsupportedOrderTypeError,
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
    FillRecord,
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

logger = logging.getLogger(__name__)

_X18 = Decimal(10) ** 18
_APPENDIX_TRIGGER = 4096
_APPENDIX_REDUCE_ONLY = 2048
_APPENDIX_ORDER_TYPE_SHIFT = 9
# Worst price bound for market-style orders: 10% through the reference, well
# inside the venue's 80-120% oracle band.
_MARKET_PRICE_BUFFER = Decimal("0.10")
# Protective stop legs rest this far through their trigger so the fired
# limit order crosses the book instead of joining the wrong side of it.
_STOP_LEG_BUFFER = Decimal("0.03")
_TERMINAL_STATUSES = frozenset({OrderStatus.FILLED, OrderStatus.CANCELLED, OrderStatus.REJECTED})
# Canceled book orders vanish from every read surface (``query_order`` only
# resolves working orders and the archive indexer keeps filled rows only),
# so a terminal result parsed this session is served from cache for a
# bounded window — the Bitfinex terminal cache pattern.
_TERMINAL_CACHE_TTL_SEC = 900.0
_OPEN_ENTRY_FANOUT = 8
_MAX_PAGES = 20
_PAGE_SIZE = 500
# The contracts endpoint reports mark and index for every product in one
# call; ticker enrichment reuses it briefly instead of calling per ticker.
_TICKER_CONTRACTS_TTL_SEC = 2.0


class NadoLinearSwapBehavior(VenueBehavior):
    """Nado USDT0 margined perpetual swaps on the Ink Sepolia testnet."""

    def __init__(self, adapter: CcxtAdapter) -> None:
        super().__init__(adapter)
        # Order digest -> unified client order id for orders this session placed.
        self._digest_to_uuid: dict[str, str] = {}
        # client order id -> (seen_at, result) for terminal states the venue
        # can no longer be asked about.
        self._terminal_cache: dict[str, tuple[float, OrderResult]] = {}
        # int64 request id -> unified client order id. The venue echoes
        # ``params.id`` on order and fill pushes, so it resolves orders whose
        # digest the session has not seen yet.
        self._request_id_uuid: dict[int, str] = {}
        # client order id -> order fields known at request build time, used
        # to enrich sparse pushes that outrun the create reply.
        self._pending_order_details: dict[str, dict[str, object]] = {}
        # Digest -> cached order details for merging sparse stream updates.
        self._order_details: dict[str, dict[str, object]] = {}
        # Worst price bounds prepared for market-style orders, keyed by cid.
        self._price_bounds: dict[str, str] = {}
        # Last non zero side seen per symbol, for synthesizing stream ids.
        self._position_sides: dict[str, str] = {}
        self._orphan_tasks: set[asyncio.Task[None]] = set()
        self._orphan_fired: set[str] = set()
        self._cached_product_ids: list[int] | None = None

    # ------------------------------------------------------------------
    # Client order id shape
    # ------------------------------------------------------------------

    def to_venue_client_order_id(self, client_order_id: str) -> str:
        venue_id = to_nado_client_order_id(client_order_id)
        return venue_id

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def declared_order_types(self) -> frozenset[OrderType]:
        """Every unified type maps onto a limit order, trigger orders included."""
        return frozenset({OrderType.MARKET, OrderType.LIMIT, OrderType.STOP, OrderType.STOP_LIMIT})

    def apply_environment(self, client: Any) -> None:
        """Select the testnet host set; Nado has no demo environment."""
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment is CcxtEnvironment.SANDBOX:
            client.set_sandbox_mode(True)
            return
        raise PlatformConnectionError(
            f"Nado provides only a testnet environment, not {environment.value}"
        )

    def client_parameters(self, parameters: dict[str, Any]) -> None:
        """Map the adapter's key pair onto Nado's wallet credentials.

        ``api_key`` carries the ``0x`` private key and ``api_secret`` the
        wallet address; ``privateKey``/``walletAddress`` are the constructor
        kwargs ccxt signs EIP-712 orders with. The builder fee is disabled —
        the testnet rejects the default builder id — unless the deployment
        overrides ``options['builderFee']``.
        """
        private_key = parameters.pop("apiKey", None)
        wallet = parameters.pop("secret", None)
        if not private_key or not wallet:
            return
        parameters["privateKey"] = private_key
        parameters["walletAddress"] = wallet
        options = parameters.setdefault("options", {})
        if not isinstance(options, dict):
            options = {}
            parameters["options"] = options
        options.setdefault("builderFee", False)

    def supports_balance_stream(self) -> bool:
        """Nado has no balance channel; REST ``fetch_balance`` is authoritative."""
        return False

    def prepare_markets(self, client: Any) -> None:
        """Backfill mark and index prices onto swap tickers.

        ccxt nado ``parse_ticker`` emits only ``last`` — the ticker endpoint
        carries no mark — but ``archiveV2PublicGetContracts`` reports
        ``mark_price`` and ``index_price`` for every product in one call.
        The wrapper enriches the unified ticker dict (cached briefly, the
        endpoint is account wide) so derivatives consumers see the venue
        mark the trigger service actually fires on.
        """
        original = client.fetch_ticker
        contracts_get = getattr(client, "archiveV2PublicGetContracts", None)
        if not callable(original) or not callable(contracts_get):
            return
        cache: dict[str, Any] = {"at": 0.0, "data": None}

        async def _contracts() -> Mapping[str, Any] | None:
            data = cache["data"]
            if (
                isinstance(data, Mapping)
                and time.monotonic() - float(cache["at"]) < _TICKER_CONTRACTS_TTL_SEC
            ):
                return data
            try:
                response = await contracts_get({})
            except Exception:
                return data if isinstance(data, Mapping) else None
            if isinstance(response, Mapping):
                cache["at"] = time.monotonic()
                cache["data"] = response
                return response
            return data if isinstance(data, Mapping) else None

        async def _fetch_ticker(symbol: Any = None, params: Any = None) -> Any:
            ticker = await original(symbol, params if params is not None else {})
            if not isinstance(ticker, dict) or ticker.get("markPrice") is not None:
                return ticker
            try:
                market = client.market(symbol)
            except Exception:
                return ticker
            info = market.get("info") if isinstance(market, Mapping) else None
            ticker_id = info.get("ticker_id") if isinstance(info, Mapping) else None
            if not isinstance(ticker_id, str):
                return ticker
            contracts = await _contracts()
            if not isinstance(contracts, Mapping):
                return ticker
            row = contracts.get(ticker_id)
            if not isinstance(row, Mapping):
                return ticker
            if row.get("mark_price") is not None:
                ticker["markPrice"] = row["mark_price"]
            if row.get("index_price") is not None:
                ticker["indexPrice"] = row["index_price"]
            return ticker

        client.fetch_ticker = _fetch_ticker

    async def prepare_streams(self, client: Any) -> None:
        """Scope the position watch to a non empty symbol list.

        ccxt nado ``watch_positions`` rejects an empty symbol list, so the
        bare call the supervisor issues would retry forever. Passing every
        swap symbol subscribes the account wide ``position_change`` stream
        (``product_id`` stays unset for more than one symbol).
        """
        watch_positions = getattr(client, "watch_positions", None)
        if not callable(watch_positions):
            return
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            return
        symbols = [
            str(market["symbol"])
            for market in markets.values()
            if isinstance(market, Mapping)
            and market.get("type") == "swap"
            and isinstance(market.get("symbol"), str)
        ]
        if not symbols:
            return

        async def _watch_positions(
            requested: Any = None,
            since: Any = None,
            limit: Any = None,
            params: Any = None,
        ) -> Any:
            return await watch_positions(
                requested if requested is not None else symbols,
                since=since,
                limit=limit,
                params=params if params is not None else {},
            )

        client.watch_positions = _watch_positions

    async def prepare_order(self, order: UnifiedOrder) -> None:
        """Resolve the worst price bound a market-style order must sign.

        Nado only accepts limit orders, so ``MARKET`` and ``STOP`` become IOC
        or trigger limits bounded 10% through a reference price — the stop
        price for stops, the last price for markets — inside the venue's
        oracle band. The bound is formatted here where awaits are allowed and
        read back by the synchronous request builder.
        """
        if order.client_order_id is None:
            raise PlatformError("Core must assign client_order_id before CCXT order placement")
        if order.order_type not in (OrderType.MARKET, OrderType.STOP):
            return
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, order.instrument)
        reference = order.stop_price if order.stop_price is not None else None
        if reference is None:
            ticker = await adapter._call("fetch_ticker", lambda: client.fetch_ticker(symbol))
            if not isinstance(ticker, Mapping):
                raise PlatformError("CCXT fetch_ticker did not return a mapping")
            last = ticker.get("last") or ticker.get("close")
            try:
                reference = as_decimal(last, field="ticker.last")
            except ValueError as exc:
                raise PlatformError(
                    f"Nado ticker for {symbol!r} has no usable price: {last!r}"
                ) from exc
        if reference <= 0:
            raise PlatformError(f"Nado reference price for {symbol!r} is not positive")
        if order.side.value == "BUY":
            bound = reference * (Decimal(1) + _MARKET_PRICE_BUFFER)
        else:
            bound = reference * (Decimal(1) - _MARKET_PRICE_BUFFER)
        self._price_bounds[order.client_order_id] = adapter._format_price(client, symbol, bound)

    # ------------------------------------------------------------------
    # Order request build and parse
    # ------------------------------------------------------------------

    def build_order_request(
        self,
        order: UnifiedOrder,
        *,
        symbol: str,
        amount: str,
        price: str | None,
        stop_price: str | None,
    ) -> CcxtOrderRequest:
        """Build the limit-only request, threading trigger and id params."""
        client_order_id = order.client_order_id
        if client_order_id is None:
            raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
        if order.take_profit is not None or order.stop_loss is not None:
            raise UnsupportedOrderTypeError(
                "Nado order level take_profit/stop_loss attachments are not certified"
            )
        if order.position_id is not None:
            raise UnsupportedOrderTypeError("Nado order placement cannot target a position_id")
        if order.time_in_force not in (TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK):
            raise UnsupportedOrderTypeError(
                f"Nado swap orders do not support time_in_force={order.time_in_force.value}"
            )

        is_buy = order.side.value == "BUY"
        if order.order_type in (OrderType.MARKET, OrderType.STOP):
            ccxt_price = self._price_bounds.pop(client_order_id, None)
            if ccxt_price is None:
                raise PlatformError("Nado market-style order is missing its prepared price bound")
        elif order.order_type is OrderType.STOP_LIMIT:
            if price is None:
                raise InvalidOrderError("price is required for limit orders")
            ccxt_price = price
        else:
            if price is None:
                raise InvalidOrderError("price is required for limit orders")
            ccxt_price = price

        venue_id = to_nado_client_order_id(client_order_id)
        self._request_id_uuid[int(venue_id)] = client_order_id
        self._pending_order_details[client_order_id] = {
            "symbol": symbol,
            "side": "buy" if is_buy else "sell",
            "type": "limit",
            "price": ccxt_price,
            "amount": amount,
            "reduceOnly": bool(order.reduce_only),
            "triggerPrice": stop_price,
        }
        params: dict[str, object] = {"id": int(venue_id)}
        # Market-style orders must cross the book, not rest: a unified
        # MARKET or STOP becomes an IOC limit at its worst price bound
        # unless the caller explicitly asked for FOK.
        tif = order.time_in_force
        if order.order_type in (OrderType.MARKET, OrderType.STOP) and tif not in (
            TimeInForce.IOC,
            TimeInForce.FOK,
        ):
            tif = TimeInForce.IOC
        if tif is TimeInForce.IOC:
            params["timeInForce"] = "IOC"
        elif tif is TimeInForce.FOK:
            params["timeInForce"] = "FOK"
        if order.reduce_only:
            params["reduceOnly"] = True
        if stop_price is not None:
            params["triggerPrice"] = stop_price
            # A buy stop fires when the oracle rises through the trigger; a
            # sell stop fires when it falls.
            params["triggerDirection"] = "ascending" if is_buy else "descending"

        return CcxtOrderRequest(
            symbol=symbol,
            order_type="limit",
            side="buy" if is_buy else "sell",
            amount=amount,
            price=ccxt_price,
            params=params,
        )

    def parse_order_result(
        self,
        entry: Mapping[str, object],
        *,
        client_order_id: str,
        fallback_time: datetime,
    ) -> OrderResult:
        """Parse one order mapping and remember digest and stream details."""
        # ``info.status`` on Nado rows is the API envelope status
        # (``success``/``failure``), not the order lifecycle; the shared
        # status mapper would misread it, so the entry is normalized first.
        result = super().parse_order_result(
            _normalized_order_entry(entry),
            client_order_id=client_order_id,
            fallback_time=fallback_time,
        )
        if result.platform_order_id is not None:
            self._digest_to_uuid[result.platform_order_id] = client_order_id
            self._cache_order_details(entry)
            symbol = entry.get("symbol")
            if isinstance(symbol, str) and symbol.strip():
                self._adapter._order_hints[client_order_id] = OrderHint(
                    symbol=symbol, trigger=self.entry_is_trigger(entry)
                )
        if result.status in _TERMINAL_STATUSES:
            self._terminal_cache[client_order_id] = (time.monotonic(), result)
        return result

    def _cached_terminal(self, client_order_id: str) -> OrderResult | None:
        """Return a session cached terminal result while it is fresh."""
        cached = self._terminal_cache.get(client_order_id)
        if cached is None:
            return None
        seen_at, result = cached
        if time.monotonic() - seen_at > _TERMINAL_CACHE_TTL_SEC:
            del self._terminal_cache[client_order_id]
            return None
        return result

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
        if nado_is_protection_entry(entry):
            return None
        self._cache_order_details(entry)
        record = translate_open_order(
            _normalized_order_entry(entry),
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="nado",
        )
        return self._with_unified_cid(record)

    def translate_stream_order(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Merge one sparse ``order_update`` push with cached order details.

        The push carries only the digest, a reason, and fill quantities; side,
        price, type, and the original amount come from the create reply or
        the last REST listing cached for that digest. An order this session
        never saw is skipped — the REST reconcile covers it.
        """
        digest = entry.get("id")
        info = entry.get("info")
        if not isinstance(digest, str) or not digest.strip():
            return None
        if not isinstance(info, Mapping):
            return None
        detail = self._stream_detail(digest, info)
        if detail is None or detail.get("protection"):
            return None
        reason = info.get("reason")
        status = {
            "placed": "open",
            "filled": "closed",
            "cancelled": "canceled",
            "expired": "expired",
            "rejected": "rejected",
        }.get(reason if isinstance(reason, str) else "", "open")

        filled_qty = _x18(info.get("filled_qty"))
        filled_price = _x18(info.get("filled_price"))
        amount_raw = detail.get("amount")
        amount: Decimal | None = None
        if amount_raw is not None:
            try:
                amount = as_decimal(amount_raw, field="amount")
            except ValueError:
                amount = None
        if amount is None or amount <= 0:
            stream_amount = _x18(info.get("amount"))
            amount = abs(stream_amount) if stream_amount is not None else Decimal(0)
        cached_filled = detail.get("filled")
        filled = (
            filled_qty
            if filled_qty is not None
            else cached_filled
            if isinstance(cached_filled, Decimal)
            else Decimal(0)
        )
        remaining = max(amount - filled, Decimal(0))
        if reason == "filled" and remaining > 0:
            status = "open"

        synthesized: dict[str, object] = {
            "id": digest,
            "symbol": entry.get("symbol") or detail.get("symbol"),
            "side": detail.get("side"),
            "type": detail.get("type") or "limit",
            "price": detail.get("price"),
            "amount": str(amount),
            "filled": str(filled),
            "remaining": str(remaining),
            "average": str(filled_price) if filled_price is not None else detail.get("average"),
            "status": status,
            "timeInForce": detail.get("timeInForce"),
            "timestamp": entry.get("timestamp"),
            "lastUpdateTimestamp": entry.get("lastUpdateTimestamp") or entry.get("timestamp"),
            "clientOrderId": self._digest_to_uuid.get(digest),
            "reduceOnly": detail.get("reduceOnly"),
            "triggerPrice": detail.get("triggerPrice"),
            "info": info,
        }
        normalized = _normalized_order_entry(synthesized)
        # A push can outrun the create reply that caches side and price;
        # skip it quietly — the REST reconcile and later pushes cover it.
        if normalized.get("price") is None or normalized.get("side") is None:
            return None
        record = order_from_stream(
            normalized,
            instrument=instrument,
            fallback_time=fallback_time,
            exchange_id="nado",
        )
        return self._with_unified_cid(record)

    def note_stream_order(self, entry: Mapping[str, object]) -> None:
        """Refresh cached details and sweep orphaned legs on protection fills.

        Trigger orders never reach the order channel, so a protective leg is
        only visible here after it fires into the book. When the venue
        reports that leg filled, the sibling leg may still wait in the
        trigger service; the flat check cancels it before it can fire into
        a later position on the same instrument.
        """
        digest = entry.get("id")
        info = entry.get("info")
        if not isinstance(digest, str) or not isinstance(info, Mapping):
            return
        detail = self._stream_detail(digest, info)
        if detail is None:
            return
        if detail.get("symbol") is None:
            symbol = entry.get("symbol")
            if isinstance(symbol, str):
                detail["symbol"] = symbol
        raw_amount = _x18(info.get("amount"))
        if raw_amount is not None and raw_amount != 0 and detail.get("side") is None:
            detail["side"] = "sell" if raw_amount < 0 else "buy"
        reason = info.get("reason")
        if reason == "filled":
            filled_qty = _x18(info.get("filled_qty"))
            if filled_qty is not None:
                detail["filled"] = filled_qty
        if reason != "filled" or not detail.get("protection"):
            return
        if digest in self._orphan_fired:
            return
        self._orphan_fired.add(digest)
        symbol = detail.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(self._cancel_orphaned_legs(symbol.strip()))
        self._orphan_tasks.add(task)
        task.add_done_callback(self._orphan_tasks.discard)

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Return *position* with the synthesized ``<symbol>:<side>`` leg id."""
        if position.position_id is not None:
            return position
        symbol = entry.get("symbol")
        side = entry.get("side")
        if not isinstance(symbol, str) or not symbol.strip() or side not in ("long", "short"):
            return position
        return replace(position, position_id=f"{symbol.strip()}:{side}")

    def translate_stream_fill(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        client_order_id: str,
    ) -> FillRecord:
        """Translate one ``fill`` push, keyed by the match submission index.

        ccxt prefers the echoed request ``id`` over ``submission_idx`` for
        the trade id, but the request id is per order — every fill of one
        order would share it and the stream dedup would drop all but the
        first. ``submission_idx`` is the per match id the archive path also
        reports, so both surfaces produce the same ``platform_fill_id``.
        """
        fill = super().translate_stream_fill(
            entry, instrument=instrument, client_order_id=client_order_id
        )
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return fill
        submission = info.get("submission_idx")
        if submission is None or isinstance(submission, bool):
            return fill
        submission_id = str(submission)
        if not submission_id or submission_id == fill.platform_fill_id:
            return fill
        return replace(fill, platform_fill_id=submission_id)

    def translate_stream_position(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> Position:
        """Translate one ``position_change`` push with a synthesized leg id.

        The push reports the absolute amount but no position id; identity is
        ``<symbol>:<side>`` like the REST path. A zero amount closes the leg,
        so the last non zero side seen for the symbol qualifies the id. ccxt
        emits one row per side for a zero push, so a flat row on a symbol with
        no remembered side keeps ``position_id=None`` and the stream
        deduplicator drops it — REST stays authoritative for closes.
        """
        position = parse_position(entry, instrument=instrument, fallback_time=fallback_time)
        symbol = entry.get("symbol")
        side = entry.get("side")
        if position.quantity != 0 and isinstance(symbol, str) and side in ("long", "short"):
            self._position_sides[symbol] = str(side)
        elif position.quantity == 0 and isinstance(symbol, str):
            side = self._position_sides.get(symbol)
        if position.position_id is None and isinstance(symbol, str) and isinstance(side, str):
            position = replace(position, position_id=f"{symbol}:{side}")
        return position

    def resolve_fill_client_order_id(
        self,
        trade: Mapping[str, object],
        id_map: Mapping[str, str],
    ) -> str:
        """File a fill under the session UUID when the digest is known."""
        order_id = trade_order_id(trade)
        if order_id is not None:
            unified = self._digest_to_uuid.get(order_id)
            if unified is not None:
                return unified
        info = trade.get("info")
        if isinstance(info, Mapping):
            unified = self._cid_for_request_id(info.get("id"))
            if unified is not None:
                return unified
        return super().resolve_fill_client_order_id(trade, id_map)

    def _with_unified_cid(self, record: OrderRecord | None) -> OrderRecord | None:
        """Substitute the session UUID for a digest keyed client id."""
        if record is None:
            return None
        digest = record.platform_order_id
        unified = self._digest_to_uuid.get(digest) if isinstance(digest, str) else None
        if unified is None or unified == record.client_order_id:
            return record
        return replace(record, client_order_id=unified, correlation_id=unified)

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry is a trigger service order, not a book order."""
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return False
        place = info.get("order")
        if isinstance(place, Mapping) and isinstance(place.get("order"), Mapping):
            return True
        create = info.get("place_order")
        if isinstance(create, Mapping) and isinstance(create.get("trigger"), Mapping):
            return True
        appendix = _appendix_int(info.get("appendix"))
        return appendix is not None and bool(appendix & _APPENDIX_TRIGGER)

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        """Cancel one order by digest, in whichever space it rests."""
        adapter = self._adapter
        client = adapter._require_client()
        found = await self._find_open_entry(client, client_order_id)
        if found is None:
            raise OrderNotFoundError(client_order_id)
        order_id = found.get("id")
        symbol = found.get("symbol")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("Nado order lookup returned no order id")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("Nado order lookup returned no symbol")
        trigger = _is_trigger_space_entry(found)
        cancelled = await adapter._call(
            "cancel_order",
            lambda: client.cancel_order(order_id, symbol, {"trigger": True} if trigger else {}),
        )
        adapter._order_refs.pop(client_order_id, None)
        # Book cancels answer with the canceled order row itself; trigger
        # cancels answer null and the listing updates asynchronously, so
        # poll the space the order was found in either way.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 15.0
        last: OrderResult | None = None
        if isinstance(cancelled, Mapping):
            result = self.parse_order_result(
                cancelled,
                client_order_id=client_order_id,
                fallback_time=datetime.now(UTC),
            )
            if result.status in _TERMINAL_STATUSES:
                return result
            last = result
        while loop.time() < deadline:
            entry = await self._find_terminal_entry(client, order_id, symbol, trigger=trigger)
            if entry is not None:
                result = self.parse_order_result(
                    entry,
                    client_order_id=client_order_id,
                    fallback_time=datetime.now(UTC),
                )
                if result.status in _TERMINAL_STATUSES:
                    return result
                last = result
            await asyncio.sleep(0.5)
        if last is not None:
            return last
        raise OrderNotFoundError(
            f"Order {client_order_id} was cancelled but could not be re-queried"
        )

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        """Return one order across the book, trigger, and archive spaces."""
        cached = self._cached_terminal(client_order_id)
        if cached is not None:
            return cached
        adapter = self._adapter
        client = adapter._require_client()
        found = await self._find_entry(client, client_order_id)
        if found is None:
            return None
        return self.parse_order_result(
            found,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through the order spaces."""
        adapter = self._adapter
        client = adapter._require_client()
        cached = self._cached_terminal(context.client_order_id)
        if cached is not None:
            return OrderResolution(kind=OrderResolutionKind.FOUND, result=cached)
        platform_id = context.platform_order_id or adapter._order_refs.get(context.client_order_id)
        if platform_id is not None:
            entry = await self._entry_by_digest(client, platform_id)
            if entry is not None:
                return adapter._resolution_for(entry, context.client_order_id)
        found = await self._find_entry(client, context.client_order_id, since=context.submitted_at)
        if found is not None:
            return adapter._resolution_for(found, context.client_order_id)
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="Nado book, trigger, and archive lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a snapshot for one outstanding submission, if any."""
        adapter = self._adapter
        client = adapter._require_client()
        platform_id = context.platform_order_id or adapter._order_refs.get(context.client_order_id)
        entry: Mapping[str, object] | None = None
        if platform_id is not None:
            entry = await self._entry_by_digest(client, platform_id)
        if entry is None:
            entry = await self._find_entry(
                client, context.client_order_id, since=context.submitted_at
            )
        if entry is None:
            return None
        return to_platform_order_snapshot(
            _normalized_order_entry(entry),
            fallback_time=datetime.now(UTC),
            exchange_id="nado",
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return every working order in both the book and trigger spaces.

        ``subaccount_orders`` is per product, so the book space fans out over
        swap markets; the trigger service accepts the full ``product_ids``
        list in one signed call.
        """
        adapter = self._adapter
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            raise PlatformConnectionError("CCXT markets are not loaded; reconnect the adapter")
        symbols = [
            str(market["symbol"])
            for market in markets.values()
            if isinstance(market, Mapping)
            and market.get("swap") is True
            and market.get("linear") is True
            and isinstance(market.get("symbol"), str)
        ]

        async def fetch_symbol_orders(symbol: str) -> list[Mapping[str, object]]:
            response = await adapter._call(
                "fetch_open_orders",
                lambda: client.fetch_open_orders(symbol, None, None, {}),
            )
            if not isinstance(response, (list, tuple)):
                raise PlatformError("CCXT fetch_open_orders did not return a list")
            return [entry for entry in response if isinstance(entry, Mapping)]

        regular: list[Mapping[str, object]] = []
        for start in range(0, len(symbols), _OPEN_ENTRY_FANOUT):
            batch = await asyncio.gather(
                *(
                    fetch_symbol_orders(symbol)
                    for symbol in symbols[start : start + _OPEN_ENTRY_FANOUT]
                )
            )
            for entries in batch:
                regular.extend(entries)
        trigger = await self._trigger_entries(client, open_only=True)
        return regular + trigger

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch private trades and group them by the order digest they join to."""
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
            lambda: client.fetch_my_trades(None, since_ms, _PAGE_SIZE, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_my_trades did not return a list")
        trade_entries = [entry for entry in response if isinstance(entry, Mapping)]
        if not trade_entries:
            return {}
        self._patch_trade_symbols(client, trade_entries)

        id_map = {platform_id: cid for cid, platform_id in adapter._order_refs.items()}
        id_map.update(self._digest_uuid_map())
        open_entries = await self.fetch_open_entries(client)
        id_map.update(order_id_client_map(open_entries, exchange_id="nado"))
        unresolved = any(
            trade_client_order_id(trade, exchange_id="nado") is None
            and trade_order_id(trade) not in id_map
            for trade in trade_entries
        )
        if unresolved:
            closed_entries = await self._closed_entries(client, since_ms=since_ms)
            id_map.update(order_id_client_map(closed_entries, exchange_id="nado"))
        return adapter._translate_fills(client, trade_entries, id_map)

    @staticmethod
    def _patch_trade_symbols(client: Any, trades: list[Mapping[str, object]]) -> None:
        """Backfill ``symbol`` on archive trades ccxt leaves unresolved.

        The archive indexer nests ``product_id`` under
        ``info.tx.match_orders`` (and the balance snapshots), so ccxt's
        top level ``product_id`` read misses it and every unpinned
        ``fetch_my_trades`` row parses with ``symbol=None``. The venue id
        still resolves through ``markets_by_id``.
        """
        markets_by_id = getattr(client, "markets_by_id", None)
        if not isinstance(markets_by_id, Mapping):
            return
        for trade in trades:
            if trade.get("symbol") is not None:
                continue
            info = trade.get("info")
            if not isinstance(info, Mapping):
                continue
            product_id = _nado_trade_product_id(info)
            if product_id is None:
                continue
            # ccxt indexes markets_by_id to a list: one entry per market
            # type sharing the numeric id.
            candidates = markets_by_id.get(str(product_id))
            if isinstance(candidates, Mapping):
                candidates = [candidates]
            if not isinstance(candidates, (list, tuple)):
                continue
            for market in candidates:
                if (
                    isinstance(market, Mapping)
                    and market.get("swap") is True
                    and isinstance(market.get("symbol"), str)
                ):
                    cast("dict[str, object]", trade)["symbol"] = market["symbol"]
                    break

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
            trigger_bases=frozenset({TrailingBasis.MARK}),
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
        """Set or reprice protection on one Nado net position.

        Each side is an independent sized reduce only trigger order; a
        reprice replaces only the sides whose trigger changed. Both legs
        fire on the oracle price — reported as the mark basis — and an
        unmentioned side keeps its resting order untouched.
        """
        if not self._protection_profile(instrument):
            return await super().modify_position_tpsl(
                instrument,
                position_id,
                take_profit=take_profit,
                stop_loss=stop_loss,
                trigger_basis=trigger_basis,
            )
        require_market_trigger(take_profit, "take_profit")
        require_market_trigger(stop_loss, "stop_loss")
        if trigger_basis is not None and trigger_basis is not TrailingBasis.MARK:
            raise InvalidOrderError(
                f"Nado triggers on the oracle price only; basis {trigger_basis.value!r} "
                "is not supported"
            )
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            await self._clear_all(client, symbol=symbol)
            raise OrderNotFoundError(position_id)
        assert entry is not None
        quantity = signed_position_quantity(entry)

        sides = await self._protection_sides(client, symbol=symbol)
        current_tp = sides.get("tp")
        current_sl = sides.get("sl")
        current_take_profit = current_tp.attachment if current_tp else None
        current_stop_loss = current_sl.attachment if current_sl else None
        take_profit_price = self.merged_protection_price(
            client, symbol, take_profit, current_take_profit
        )
        stop_loss_price = self.merged_protection_price(client, symbol, stop_loss, current_stop_loss)

        await self.validate_protection_prices(
            instrument,
            quantity,
            take_profit=take_profit if take_profit is not None else current_take_profit,
            stop_loss=stop_loss if stop_loss is not None else current_stop_loss,
            take_profit_basis=TrailingBasis.MARK,
            stop_loss_basis=TrailingBasis.MARK,
        )

        cancelled: list[Mapping[str, object]] = []
        placements: list[tuple[str, str]] = []
        for kind, target_price, current in (
            ("tp", take_profit_price, current_tp),
            ("sl", stop_loss_price, current_sl),
        ):
            if target_price is None:
                if current is not None:
                    cancelled.extend(current.entries)
                continue
            current_price = (
                current.attachment.trigger_price if current and current.attachment else None
            )
            unchanged = (
                current is not None
                and current_price is not None
                and as_decimal(target_price, field="trigger price") == current_price
            )
            if unchanged:
                continue
            if current is not None:
                cancelled.extend(current.entries)
            placements.append((kind, target_price))
        if cancelled:
            await self._cancel_entries(client, cancelled)
            await adapter._await_owned_cancelled(
                lambda: self._remaining_entries(client, symbol=symbol, entries=cancelled)
            )
        for kind, leg_price in placements:
            await self._place_leg(
                client,
                symbol,
                position_id=position_id,
                quantity=quantity,
                kind=kind,
                trigger_price=leg_price,
            )

    async def get_position_tpsl(
        self, instrument: Instrument, position_id: str
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read protection from the owned reduce only trigger legs."""
        if not self._protection_profile(instrument):
            return await super().get_position_tpsl(instrument, position_id)
        adapter = self._adapter
        client = adapter._require_client()
        symbol = adapter._order_symbol(client, instrument)
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or signed_position_quantity(entry) == 0:
            return None
        sides = await self._protection_sides(client, symbol=symbol)
        return (
            sides["tp"].attachment if "tp" in sides else None,
            sides["sl"].attachment if "sl" in sides else None,
        )

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides; a flat position clears all."""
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
        entry = await self._position_entry(client, symbol=symbol, position_id=position_id)
        flat = entry is None or signed_position_quantity(entry) == 0
        sides = await self._protection_sides(client, symbol=symbol)
        to_cancel: list[Mapping[str, object]] = []
        if flat:
            for side in sides.values():
                to_cancel.extend(side.entries)
        else:
            if take_profit and "tp" in sides:
                to_cancel.extend(sides["tp"].entries)
            if stop_loss and "sl" in sides:
                to_cancel.extend(sides["sl"].entries)
        if not to_cancel:
            return
        await self._cancel_entries(client, to_cancel)
        await self._adapter._await_owned_cancelled(
            lambda: self._remaining_entries(client, symbol=symbol, entries=to_cancel)
        )

    # ------------------------------------------------------------------
    # Private lookups
    # ------------------------------------------------------------------

    async def _find_open_entry(
        self, client: Any, client_order_id: str
    ) -> Mapping[str, object] | None:
        """Find one working order by digest or unified client order id."""
        digest = self._digest_for_cid(client_order_id)
        entries = await self.fetch_open_entries(client)
        for entry in entries:
            if entry.get("id") == digest or self._entry_cid(entry) == client_order_id:
                self._remember_hint(client_order_id, entry)
                return entry
        return None

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        *,
        since: datetime | None = None,
    ) -> Mapping[str, object] | None:
        """Find one order across open, trigger, and archive listings."""
        found = await self._find_open_entry(client, client_order_id)
        if found is not None:
            return found
        digest = self._digest_for_cid(client_order_id)
        trigger_entries = await self._trigger_entries(client, open_only=False)
        for entry in trigger_entries:
            if entry.get("id") == digest or self._entry_cid(entry) == client_order_id:
                self._remember_hint(client_order_id, entry)
                return entry
        closed = await self._closed_entries(client, since_ms=self._history_since_ms(since))
        for entry in closed:
            if entry.get("id") == digest or self._entry_cid(entry) == client_order_id:
                self._remember_hint(client_order_id, entry)
                return entry
        return None

    async def _entry_by_digest(self, client: Any, digest: str) -> Mapping[str, object] | None:
        """Fetch one order by digest across the book and trigger spaces."""
        symbol = self._symbol_for_digest(digest)
        if symbol is not None:
            try:
                response = await self._adapter._call(
                    "fetch_order",
                    lambda: client.fetch_order(digest, symbol, {}),
                )
            except OrderNotFoundError:
                response = None
            if isinstance(response, Mapping):
                return response
        for entry in await self._trigger_entries(client, open_only=False):
            if entry.get("id") == digest:
                return entry
        return None

    async def _find_terminal_entry(
        self,
        client: Any,
        digest: str,
        symbol: str,
        *,
        trigger: bool,
    ) -> Mapping[str, object] | None:
        """Re-read one order after a cancel in the space it was found."""
        if trigger:
            for entry in await self._trigger_entries(client, open_only=False):
                if entry.get("id") == digest:
                    return entry
            return None
        try:
            response = await self._adapter._call(
                "fetch_order", lambda: client.fetch_order(digest, symbol, {})
            )
        except OrderNotFoundError:
            return None
        return response if isinstance(response, Mapping) else None

    def _digest_for_cid(self, client_order_id: str) -> str | None:
        """Resolve a unified client order id to its venue digest."""
        digest = self._adapter._order_refs.get(client_order_id)
        if digest is not None:
            return digest
        if client_order_id.startswith("ccxt-0x"):
            return client_order_id[len("ccxt-") :]
        return None

    def _entry_cid(self, entry: Mapping[str, object]) -> str:
        """Return the unified client order id an entry presents."""
        digest = entry.get("id")
        if isinstance(digest, str) and digest in self._digest_to_uuid:
            return self._digest_to_uuid[digest]
        return f"ccxt-{digest}" if isinstance(digest, str) else ""

    def _remember_hint(self, client_order_id: str, entry: Mapping[str, object]) -> None:
        symbol = entry.get("symbol")
        if isinstance(symbol, str) and symbol.strip():
            self._adapter._order_hints[client_order_id] = OrderHint(
                symbol=symbol, trigger=_is_trigger_space_entry(entry)
            )
        digest = entry.get("id")
        if isinstance(digest, str) and digest.strip() and digest not in self._digest_to_uuid:
            # A venue request id echo can map back only within the session;
            # the digest stays the record key either way.
            pass

    def _symbol_for_digest(self, digest: str) -> str | None:
        """Return the symbol a digest is known under, if cached."""
        for entries_source in (self._order_details,):
            detail = entries_source.get(digest)
            if detail is not None:
                symbol = detail.get("symbol")
                if isinstance(symbol, str):
                    return symbol
        return None

    def _digest_uuid_map(self) -> dict[str, str]:
        """Return ``digest -> client order id`` for session orders."""
        return dict(self._digest_to_uuid)

    async def _trigger_entries(self, client: Any, *, open_only: bool) -> list[Mapping[str, object]]:
        """List trigger service orders across every swap product.

        One signed ``list_trigger_orders`` call carries the full
        ``product_ids`` list; rows are parsed with no pinned market so each
        resolves its own symbol.
        """
        adapter = self._adapter
        product_ids = await self._swap_product_ids(client)
        response = await adapter._call(
            "fetch_orders",
            lambda: client.fetch_orders(
                None, None, _PAGE_SIZE, {"trigger": True, "product_ids": product_ids}
            ),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_orders did not return a list")
        entries = [entry for entry in response if isinstance(entry, Mapping)]
        if open_only:
            entries = [entry for entry in entries if entry.get("status") in ("open", "pending")]
        return entries

    async def _swap_product_ids(self, client: Any) -> list[int]:
        """Return the integer product ids of every linear swap market."""
        if self._cached_product_ids is not None:
            return self._cached_product_ids
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            raise PlatformConnectionError("CCXT markets are not loaded; reconnect the adapter")
        ids: list[int] = []
        for market in markets.values():
            if not isinstance(market, Mapping) or market.get("swap") is not True:
                continue
            if market.get("linear") is not True:
                continue
            raw_id = market.get("id")
            if isinstance(raw_id, bool):
                continue
            if isinstance(raw_id, int):
                ids.append(raw_id)
            elif isinstance(raw_id, str) and raw_id.isdigit():
                ids.append(int(raw_id))
        self._cached_product_ids = ids
        return ids

    async def _closed_entries(
        self, client: Any, *, since_ms: int | None
    ) -> list[Mapping[str, object]]:
        """Read the archive indexer order listing across all products."""
        response = await self._adapter._call(
            "fetch_closed_orders",
            lambda: client.fetch_closed_orders(None, since_ms, _PAGE_SIZE, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_closed_orders did not return a list")
        return [entry for entry in response if isinstance(entry, Mapping)]

    @staticmethod
    def _history_since_ms(reference: datetime | None) -> int | None:
        if reference is None:
            return None
        return max(0, int(reference.timestamp() * 1000) - FILL_LOOKBACK_MARGIN_MS)

    # ------------------------------------------------------------------
    # Position protection internals
    # ------------------------------------------------------------------

    def _protection_profile(self, instrument: Instrument) -> bool:
        """Whether the configured profile can carry position protection."""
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
        response = await self._adapter._call(
            "fetch_positions",
            lambda: client.fetch_positions(None, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")
        matches: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping) or entry.get("symbol") != symbol:
                continue
            if position_id not in (entry.get("id"), f"{symbol}:{entry.get('side')}", symbol):
                continue
            matches.append(entry)
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"Nado returned multiple positions for id {position_id!r} on {symbol}"
            )
        return matches[0]

    async def _protection_entries(self, client: Any, *, symbol: str) -> list[Mapping[str, object]]:
        """Return every owned protective order resting on *symbol*.

        Waiting legs live in the trigger space; a fired leg can rest as a
        regular reduce only book order, so both spaces are scanned for the
        flagged request id.
        """
        owned: list[Mapping[str, object]] = []
        for entry in await self._trigger_entries(client, open_only=True):
            if entry.get("symbol") == symbol and nado_is_protection_entry(entry):
                owned.append(entry)
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(symbol, None, None, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        for entry in response:
            if (
                isinstance(entry, Mapping)
                and entry.get("symbol") == symbol
                and nado_is_protection_entry(entry)
            ):
                owned.append(entry)
        return owned

    async def _protection_sides(self, client: Any, *, symbol: str) -> dict[str, _ProtectionSide]:
        """Group the instrument's protective orders by protection side."""
        entries = await self._protection_entries(client, symbol=symbol)
        sides: dict[str, _ProtectionSide] = {}
        for entry in entries:
            parsed = parse_nado_protection_entry(entry)
            kind = "tp" if parsed.take_profit is not None else "sl"
            if kind in sides:
                raise PlatformError(
                    "Nado reports more than one protective order for one protection side"
                )
            sides[kind] = _ProtectionSide(
                entries=[entry],
                attachment=parsed.take_profit or parsed.stop_loss,
                basis=None,
            )
        return sides

    async def _cancel_entries(
        self,
        client: Any,
        entries: list[Mapping[str, object]],
    ) -> None:
        """Cancel resting protective orders in whichever space they hold."""
        adapter = self._adapter
        for entry in entries:
            order_id = entry.get("id")
            symbol = entry.get("symbol")
            if not isinstance(order_id, str) or not order_id.strip():
                raise PlatformError("Nado protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("Nado protective order has no symbol")
            trigger = _is_trigger_space_entry(entry)

            async def cancel_one(
                venue_id: str = order_id,
                market_symbol: str = symbol,
                is_trigger: bool = trigger,
            ) -> Any:
                return await client.cancel_order(
                    venue_id, market_symbol, {"trigger": True} if is_trigger else {}
                )

            try:
                await adapter._call("cancel_order", cancel_one)
            except OrderNotFoundError:
                continue

    async def _remaining_entries(
        self,
        client: Any,
        *,
        symbol: str,
        entries: list[Mapping[str, object]],
    ) -> list[Mapping[str, object]]:
        """Return which of *entries* the venue still reports as open."""
        remaining = await self._protection_entries(client, symbol=symbol)
        wanted = {entry.get("id") for entry in entries}
        return [entry for entry in remaining if entry.get("id") in wanted]

    async def _clear_all(self, client: Any, *, symbol: str) -> None:
        """Cancel every protective order on *symbol*."""
        owned = await self._protection_entries(client, symbol=symbol)
        if not owned:
            return
        await self._cancel_entries(client, owned)
        await self._adapter._await_owned_cancelled(
            lambda: self._protection_entries(client, symbol=symbol)
        )

    async def _place_leg(
        self,
        client: Any,
        symbol: str,
        *,
        position_id: str,
        quantity: Decimal,
        kind: str,
        trigger_price: str,
    ) -> None:
        """Place one sized reduce only trigger order for *kind*.

        The leg opposes the position and carries ``reduceOnly``; the venue
        derives the oracle trigger direction from the side and the
        ``stopLossPrice``/``takeProfitPrice`` param. The take profit leg
        rests its limit at the target; the stop loss leg rests 3% through
        the trigger so the fired order crosses the book. The deterministic
        ``ute<hash>`` client id hashes into the request id space with the
        ``2**52`` protection flag set.
        """
        if quantity == 0:
            raise PlatformError("a protective order needs a non zero position quantity")
        adapter = self._adapter
        long = quantity > 0
        side = "sell" if long else "buy"
        amount = adapter._format_amount(client, symbol, abs(quantity))
        trigger_value = as_decimal(trigger_price, field="trigger price")
        if kind == "tp":
            limit_value = trigger_value
            take_profit_price: str | None = trigger_price
            stop_loss_price: str | None = None
        elif kind == "sl":
            factor = Decimal(1) - _STOP_LEG_BUFFER if long else Decimal(1) + _STOP_LEG_BUFFER
            limit_value = trigger_value * factor
            take_profit_price = None
            stop_loss_price = trigger_price
        else:
            raise PlatformError(f"Nado protective order kind {kind!r} is not supported")
        limit_price = adapter._format_price(client, symbol, limit_value)
        trigger_formatted = adapter._format_price(client, symbol, trigger_value)
        take_profit_id, stop_loss_id = nado_protection_client_order_ids(
            position_id,
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
        )
        leg_id = take_profit_id if kind == "tp" else stop_loss_id
        if leg_id is None:
            raise PlatformError("Nado protective order id could not be derived")
        venue_id = to_nado_client_order_id(leg_id)
        self._request_id_uuid[int(venue_id)] = leg_id
        self._pending_order_details[leg_id] = {
            "symbol": symbol,
            "side": side,
            "type": "limit",
            "price": limit_price,
            "amount": amount,
            "reduceOnly": True,
            "triggerPrice": trigger_formatted,
            "protection": True,
        }
        params: dict[str, object] = {
            "id": int(venue_id),
            "reduceOnly": True,
        }
        if kind == "sl":
            params["stopLossPrice"] = trigger_formatted
        else:
            params["takeProfitPrice"] = trigger_formatted

        async def place() -> Any:
            return await client.create_order(symbol, "limit", side, amount, limit_price, params)

        entry = await adapter._call("create_order", place)
        if isinstance(entry, Mapping):
            digest = entry.get("id")
            if isinstance(digest, str) and digest.strip():
                self._digest_to_uuid[digest] = leg_id
                detail = self._order_details.setdefault(digest, {})
                detail.update(
                    {
                        "symbol": symbol,
                        "side": side,
                        "type": "limit",
                        "price": limit_price,
                        "amount": abs(quantity),
                        "reduceOnly": True,
                        "triggerPrice": trigger_formatted,
                        "protection": True,
                    }
                )

    # ------------------------------------------------------------------
    # Stream/order detail cache
    # ------------------------------------------------------------------

    def _cid_for_request_id(self, value: object) -> str | None:
        """Return the unified client order id a venue request id maps to."""
        if isinstance(value, bool):
            return None
        if isinstance(value, int):
            key = value
        elif isinstance(value, float) and value.is_integer():
            key = int(value)
        elif isinstance(value, str) and value.strip().isdigit():
            key = int(value.strip())
        else:
            return None
        return self._request_id_uuid.get(key)

    def _stream_detail(self, digest: str, info: Mapping[str, object]) -> dict[str, object] | None:
        """Return cached order details for one push, enriched by request id.

        Pushes can arrive before the create reply caches the digest, but
        they echo the ``params.id`` request id sent at build time; the
        pending request details then supply side, price, and amount. The
        digest is bound to the unified id so later fills join too.
        """
        detail = self._order_details.get(digest)
        cid = self._cid_for_request_id(info.get("id"))
        if cid is None:
            return detail
        self._digest_to_uuid.setdefault(digest, cid)
        pending = self._pending_order_details.get(cid)
        if pending is None:
            return detail
        merged = dict(pending)
        if detail is not None:
            merged.update({key: value for key, value in detail.items() if value is not None})
        self._order_details[digest] = merged
        return merged

    def _cache_order_details(self, entry: Mapping[str, object]) -> None:
        """Remember the fields sparse stream pushes cannot carry."""
        digest = entry.get("id")
        if not isinstance(digest, str) or not digest.strip():
            return
        normalized = _normalized_order_entry(entry)
        detail = self._order_details.setdefault(digest, {})
        for key in (
            "symbol",
            "side",
            "type",
            "price",
            "amount",
            "average",
            "timeInForce",
            "reduceOnly",
            "triggerPrice",
        ):
            value = normalized.get(key)
            if value is not None:
                detail[key] = value
        if nado_is_protection_entry(entry):
            detail["protection"] = True

    async def _cancel_orphaned_legs(self, symbol: str) -> None:
        """Drop every resting protection leg on *symbol* when it is flat."""
        adapter = self._adapter
        client = adapter._client
        if client is None:
            return
        try:
            # The position row can lag the terminal order push by a moment.
            await asyncio.sleep(1.0)
            response = await adapter._call(
                "fetch_positions",
                lambda: client.fetch_positions(None, {}),
            )
            if isinstance(response, (list, tuple)):
                for position in response:
                    if (
                        isinstance(position, Mapping)
                        and position.get("symbol") == symbol
                        and signed_position_quantity(position) != 0
                    ):
                        return
            await self._clear_all(client, symbol=symbol)
        except Exception:
            logger.exception("Nado orphaned protection cleanup failed for %s", symbol)


# ---------------------------------------------------------------------------
# Module helpers
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _ProtectionSide:
    """One side of a position's owned protection, with its venue entries."""

    entries: list[Mapping[str, object]]
    attachment: TpSlAttachment | None
    basis: TrailingBasis | None


def _nado_trade_product_id(info: Mapping[str, object]) -> object:
    """Return the product id buried in an archive trade's raw payload."""
    tx = info.get("tx")
    if isinstance(tx, Mapping):
        match_orders = tx.get("match_orders")
        if isinstance(match_orders, Mapping):
            product_id = match_orders.get("product_id")
            if product_id is not None:
                return product_id
    for balance_key in ("pre_balance", "post_balance"):
        balance = info.get(balance_key)
        if not isinstance(balance, Mapping):
            continue
        base = balance.get("base")
        if not isinstance(base, Mapping):
            continue
        perp = base.get("perp")
        if isinstance(perp, Mapping) and perp.get("product_id") is not None:
            return perp["product_id"]
    return info.get("product_id")


def _x18(value: object) -> Decimal | None:
    """Return an x18 fixed point field as a decimal, or ``None``."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        return as_decimal(value, field="x18") / _X18
    except ValueError:
        return None


def _appendix_int(value: object) -> int | None:
    """Return the appendix bitfield as an int, or ``None``."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return None


def _appendix_time_in_force(appendix: int) -> str:
    """Decode the appendix order type bits into a unified time in force.

    ``3`` is post only, which the unified model cannot express; it rests
    like a GTC order so it maps to ``GTC``.
    """
    order_type = (appendix >> _APPENDIX_ORDER_TYPE_SHIFT) & 3
    return {0: "GTC", 1: "IOC", 2: "FOK", 3: "GTC"}[order_type]


def _is_trigger_space_entry(entry: Mapping[str, object]) -> bool:
    """Whether *entry* is a trigger service row rather than a book row.

    The space is told by the row shape: trigger listings wrap the place
    order under ``info.order``, book rows and archive rows are flat. The
    appendix trigger bit survives on a fired order, so it cannot decide
    the space a cancel must target.
    """
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return False
    place = info.get("order")
    return isinstance(place, Mapping) and isinstance(place.get("order"), Mapping)


def _normalized_order_entry(entry: Mapping[str, object]) -> Mapping[str, object]:
    """Return *entry* with the order fields ccxt leaves unset or venue raw.

    Nado order rows are mappings, not the unified shape the shared
    translators expect for trigger orders: trigger service rows nest the
    signed order and the oracle trigger condition under ``info.order``,
    archive rows carry ``info.status`` strings the shared status mapper
    would misread, and the appendix bitfield carries ``reduceOnly``, the
    time in force, and the trigger flag. Every field the shared translators
    read is rewritten here; entries without a recognizable raw payload pass
    through with ``info.status`` stripped.
    """
    normalized = dict(entry)
    info = entry.get("info")
    if not isinstance(info, Mapping):
        return normalized
    normalized["info"] = {key: value for key, value in info.items() if key != "status"}

    place = info.get("order")
    if isinstance(place, Mapping) and isinstance(place.get("order"), Mapping):
        raw_order = place["order"]
        appendix = _appendix_int(raw_order.get("appendix"))
        if appendix is not None:
            normalized["reduceOnly"] = bool(appendix & _APPENDIX_REDUCE_ONLY)
            normalized["timeInForce"] = _appendix_time_in_force(appendix)
        trigger = place.get("trigger")
        requirement: object = None
        if isinstance(trigger, Mapping):
            price_trigger = trigger.get("price_trigger")
            if isinstance(price_trigger, Mapping):
                requirement = price_trigger.get("price_requirement")
        if isinstance(requirement, Mapping):
            above = _x18(requirement.get("oracle_price_above"))
            below = _x18(requirement.get("oracle_price_below"))
            trigger_price = above if above is not None else below
            if trigger_price is not None:
                normalized["triggerPrice"] = str(trigger_price)
        return normalized

    appendix = _appendix_int(info.get("appendix"))
    if appendix is not None:
        normalized["reduceOnly"] = bool(appendix & _APPENDIX_REDUCE_ONLY)
        tif = normalized.get("timeInForce")
        if tif == "PO":
            normalized["timeInForce"] = "GTC"
        elif tif is None:
            normalized["timeInForce"] = _appendix_time_in_force(appendix)
    return normalized
