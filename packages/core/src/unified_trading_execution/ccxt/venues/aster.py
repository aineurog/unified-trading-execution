"""Aster (asterdex) linear swap behavior.

Aster is a Binance futures style venue: one order space for regular and
trigger orders (``STOP_MARKET``/``TAKE_PROFIT_MARKET`` rest beside plain
orders and share ``clientOrderId`` lookups and cancel), ``positionSide`` is
always ``BOTH`` one way mode, and the client order id is a plain string that
round trips verbatim — no codec is needed.

The account model is a master wallet plus registered agent (API) wallets.
ccxt signs every private call as an EIP-712 ``AsterSignTransaction`` with the
agent private key; ``user`` must name the master wallet while ``signer``
defaults to the key's own address. ``api_key`` carries the agent private key
and ``api_secret`` the master wallet address; the behavior stashes the master
address in ``options['asterUserAddress']`` and wraps ``client.sign`` so every
private request — REST and the WS listenKey alike — carries ``user`` without
per call params.

ccxt ships no sandbox route: the venue has no ``urls.test`` and no
``set_sandbox_mode``. The sandbox profile therefore rewrites the REST section
URLs and the pro WebSocket URLs to the ``*-testnet.com`` hosts and pins
``options['v3ChainId']=714`` (1666 is production) with ``builderFee`` off —
the builder bootstrap rejects accounts without a registered builder.

Market quirks handled here: testnet ``exchangeInfo`` lists contracts in
``PRE_SETTLE`` status that collide with live symbols under the same unified
name (a ``BNBUSDT`` row whose base asset is ETH stole ``ETH/USDT:USDT``), so
``prepare_markets`` swaps in the ``TRADING`` candidate when one exists and
drops the row otherwise; and ``fetch_ticker`` reports ``last`` only, so the
wrapper backfills ``markPrice``/``indexPrice`` from the public
``premiumIndex`` endpoint the way Nado backfills from its contracts call.

Order operations need an explicit symbol on this venue (``fetch_order``,
``cancel_order``, and ``fetch_orders`` all require one, and there is no
``fetch_closed_orders``), so lookups resolve the symbol from the session
order hint first, then the account wide open order listing, then the trade
ledger for the platform id, and finally a bounded per symbol history fan
out. Fills join trades to orders through ``orderId`` exactly like the other
Binance style venues.

Position protection is two owned reduce only market on trigger legs per
position — ``STOP_MARKET`` for the stop loss and ``TAKE_PROFIT_MARKET`` for
the take profit — with deterministic ``ute<hash>`` client order ids. The
trigger basis is ``workingType``: ``CONTRACT_PRICE`` (last, the venue
default) or ``MARK_PRICE``. The balance stream rows carry wallet totals
without free or used, so REST ``fetch_balance`` stays authoritative.

Verified on testnet; see ``not_push/ccxt/aster/ASTER_FINDINGS.md``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from unified_trading_execution.adapter import (
    Adapter,
    PositionProtectionCapability,
)
from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import (
    CcxtOrderRequest,
    entry_client_order_id,
)
from unified_trading_execution.ccxt.positions import parse_position
from unified_trading_execution.ccxt.profiles import CcxtEnvironment, CcxtMarketType
from unified_trading_execution.ccxt.protection import (
    aster_is_protection_id,
    aster_protection_client_order_ids,
    aster_trigger_working_type,
    is_aster_protection_entry,
    parse_aster_protection_entry,
)
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    MAX_PAGES,
    order_id_client_map,
    to_platform_order_snapshot,
    trade_client_order_id,
    trade_order_id,
)
from unified_trading_execution.ccxt.venues.base import (
    VenueBehavior,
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
    OrderSide,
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
    UnifiedOrder,
)
from unified_trading_execution.types.position import Position

if TYPE_CHECKING:
    from unified_trading_execution.ccxt.adapter import CcxtAdapter

logger = logging.getLogger(__name__)

_EXCHANGE_ID = "aster"
# ccxt signs v3 orders against the production chain id 1666 by default; the
# testnet signs against 714.
_TESTNET_CHAIN_ID = 714
_TESTNET_API = "https://fapi.asterdex-testnet.com/fapi"
_TESTNET_SAPI = "https://sapi.asterdex-testnet.com/api"
_TESTNET_WS_PUBLIC = {
    "spot": "wss://sstream.asterdex-testnet.com/stream",
    "swap": "wss://fstream.asterdex-testnet.com/stream",
}
_TESTNET_WS_PRIVATE = {
    "spot": "wss://sstream.asterdex-testnet.com/ws",
    "swap": "wss://fstream.asterdex-testnet.com/ws",
}
# Order types that rest as venue trigger orders in the same order space.
_TRIGGER_ORDER_TYPES = frozenset(
    {"STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}
)
# ccxt.pro lowercases the streamed order type before the uppercase lookup
# table, so trigger orders arrive as raw lowercase names; REST parses the
# same orders to plain limit/market plus ``triggerPrice``. Normalize the
# stream spelling to the REST one before shared translation.
_STREAM_ORDER_TYPES = {
    "stop": "limit",
    "stop_market": "market",
    "take_profit": "limit",
    "take_profit_market": "market",
    "trailing_stop_market": "market",
}
_TERMINAL_STATUSES = frozenset({OrderStatus.FILLED, OrderStatus.CANCELLED, OrderStatus.REJECTED})
# The ticker mark backfill reuses one premiumIndex call briefly; it reports
# every perpetual in a single response.
_TICKER_PREMIUM_TTL_SEC = 2.0
# userTrades caps at 1000 rows per call; fromId paginates by trade id.
_TRADES_PAGE_LIMIT = 1000
# The per symbol order history fan out only runs when no cheaper lookup
# resolved the symbol; bound it to a recent window.
_HISTORY_LOOKBACK_MS = 7 * 24 * 3_600_000
_HISTORY_FANOUT = 8


class AsterLinearSwapBehavior(VenueBehavior):
    """Aster USDT margined perpetual swaps on the asterdex testnet."""

    def __init__(self, adapter: CcxtAdapter) -> None:
        super().__init__(adapter)
        # Last non zero side seen per symbol, for synthesizing stream ids.
        self._position_sides: dict[str, str] = {}

    # ------------------------------------------------------------------
    # Capabilities and connection
    # ------------------------------------------------------------------

    def apply_environment(self, client: Any) -> None:
        """Rewrite the endpoint set for the testnet; Aster has no demo mode."""
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.LIVE:
            return
        if environment is not CcxtEnvironment.SANDBOX:
            raise PlatformConnectionError(
                f"Aster provides only a testnet environment, not {environment.value}"
            )
        urls = getattr(client, "urls", None)
        api = urls.get("api") if isinstance(urls, dict) else None
        if not isinstance(api, dict):
            raise PlatformConnectionError("CCXT aster client has no api url map")
        for section, url in (
            ("fapiPublic", _TESTNET_API),
            ("fapiPrivate", _TESTNET_API),
            ("sapiPublic", _TESTNET_SAPI),
            ("sapiPrivate", _TESTNET_SAPI),
        ):
            api[section] = url
        ws = api.get("ws")
        if isinstance(ws, dict):
            ws["public"] = dict(_TESTNET_WS_PUBLIC)
            ws["private"] = dict(_TESTNET_WS_PRIVATE)
        self._install_user_parameter(client)

    @staticmethod
    def _install_user_parameter(client: Any) -> None:
        """Inject ``user`` (the master wallet) into every private signature.

        ccxt derives ``user`` from the agent private key, which names the
        agent — the venue wants the master wallet instead. ``params`` merge
        last inside ``sign()``, so a ``user`` key on the request params wins;
        wrapping ``sign`` applies that to every private call including the WS
        listenKey, where no per call params exist.
        """
        options = getattr(client, "options", None)
        user = options.get("asterUserAddress") if isinstance(options, dict) else None
        if not isinstance(user, str) or not user.strip():
            return
        original_sign = getattr(client, "sign", None)
        if not callable(original_sign):
            return

        def _sign(
            path: str,
            api: Any = None,
            method: str = "GET",
            params: Any = None,
        ) -> Any:
            if isinstance(api, (list, tuple)) and api and str(api[0]).endswith("Private"):
                merged = dict(params) if isinstance(params, dict) else {}
                merged.setdefault("user", user)
                params = merged
            return original_sign(path, api, method, params)

        client.sign = _sign

    def client_parameters(self, parameters: dict[str, Any]) -> None:
        """Map the adapter's key pair onto Aster's agent credentials.

        ``api_key`` carries the agent ``0x`` private key (the signer) and
        ``api_secret`` the master wallet address (``user``). The builder fee
        bootstrap is disabled — the testnet rejects accounts without a
        registered builder — and the sandbox pins the testnet chain id.
        """
        options = parameters.setdefault("options", {})
        if not isinstance(options, dict):
            options = {}
            parameters["options"] = options
        # The profile is swap only; without this every symbol-less private
        # call — balance, open orders, trades, and every watch — routes to
        # the spot endpoints.
        options["defaultType"] = "swap"
        options.setdefault("builderFee", False)
        # ccxt refuses a symbol-less fetchOpenOrders unless acknowledged;
        # the account wide listing is the open order mirror and one call
        # beats fanning out over every market despite the heavier quota.
        fetch_open_orders = options.setdefault("fetchOpenOrders", {})
        if isinstance(fetch_open_orders, dict):
            fetch_open_orders["warnIfNoSymbol"] = False
        private_key = parameters.pop("apiKey", None)
        user = parameters.pop("secret", None)
        if not private_key:
            return
        parameters["privateKey"] = private_key
        if user:
            options["asterUserAddress"] = str(user)
        environment = self._adapter._config.environment
        if environment is CcxtEnvironment.SANDBOX:
            options.setdefault("v3ChainId", _TESTNET_CHAIN_ID)

    def supports_balance_stream(self) -> bool:
        """Report that the balance channel cannot feed the unified model.

        ``ACCOUNT_UPDATE`` balance rows carry ``wb``/``cw``/``bc`` — wallet
        totals and a delta — but never free or used, so there is no margin in
        use to publish. REST ``fetch_balance`` stays authoritative.
        """
        return False

    def prepare_markets(self, client: Any) -> None:
        """Repair delisted contracts and backfill ticker mark prices.

        Testnet ``exchangeInfo`` lists ``PRE_SETTLE`` contracts that collide
        with live symbols under one unified name — a ``BNBUSDT`` row whose
        base asset is ETH took ``ETH/USDT:USDT`` — so each non ``TRADING``
        swap row is replaced by a ``TRADING`` candidate with the same
        unified symbol when one exists in ``markets_by_id`` and dropped
        otherwise. The ``fetch_ticker`` wrapper then stamps ``markPrice`` /
        ``indexPrice`` from ``premiumIndex`` (one public call for every
        perpetual, cached briefly) because the ticker endpoint reports
        ``last`` only.
        """
        self._repair_market_collisions(client)
        self._wrap_fetch_ticker(client)

    @staticmethod
    def _repair_market_collisions(client: Any) -> None:
        markets = getattr(client, "markets", None)
        by_id = getattr(client, "markets_by_id", None)
        if not isinstance(markets, dict) or not isinstance(by_id, dict):
            return
        for symbol, market in list(markets.items()):
            if not isinstance(market, Mapping) or market.get("swap") is not True:
                continue
            info = market.get("info")
            status = info.get("status") if isinstance(info, Mapping) else None
            if not isinstance(status, str) or status == "TRADING":
                continue
            replacement = None
            for rows in by_id.values():
                candidates = rows if isinstance(rows, list) else [rows]
                for candidate in candidates:
                    if (
                        isinstance(candidate, Mapping)
                        and candidate.get("symbol") == symbol
                        and candidate.get("swap") is True
                        and isinstance(candidate.get("info"), Mapping)
                        and candidate["info"].get("status") == "TRADING"
                    ):
                        replacement = candidate
                        break
                if replacement is not None:
                    break
            if replacement is not None:
                markets[symbol] = replacement
            else:
                del markets[symbol]
        symbols = getattr(client, "symbols", None)
        if isinstance(symbols, list):
            client.symbols = [s for s in symbols if s in markets]

    @staticmethod
    def _wrap_fetch_ticker(client: Any) -> None:
        original = getattr(client, "fetch_ticker", None)
        premium_index = getattr(client, "fapiPublicGetV3PremiumIndex", None)
        if not callable(original) or not callable(premium_index):
            return
        cache: dict[str, Any] = {"at": 0.0, "rows": None}

        async def _premium_rows() -> Any:
            rows = cache["rows"]
            if isinstance(rows, list) and time.monotonic() - float(cache["at"]) < (
                _TICKER_PREMIUM_TTL_SEC
            ):
                return rows
            try:
                response = await premium_index({})
            except Exception:
                return rows
            if isinstance(response, list):
                cache["at"] = time.monotonic()
                cache["rows"] = response
                return response
            return rows

        async def _fetch_ticker(symbol: Any = None, params: Any = None) -> Any:
            ticker = await original(symbol, params if params is not None else {})
            if not isinstance(ticker, dict) or ticker.get("markPrice") is not None:
                return ticker
            try:
                market = client.market(symbol)
            except Exception:
                return ticker
            market_id = market.get("id") if isinstance(market, Mapping) else None
            if not isinstance(market_id, str):
                return ticker
            rows = await _premium_rows()
            if not isinstance(rows, list):
                return ticker
            for row in rows:
                if not isinstance(row, Mapping) or row.get("symbol") != market_id:
                    continue
                if row.get("markPrice") is not None:
                    ticker["markPrice"] = row["markPrice"]
                if row.get("indexPrice") is not None:
                    ticker["indexPrice"] = row["indexPrice"]
                break
            return ticker

        client.fetch_ticker = _fetch_ticker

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
        """Build the request; ``triggerPrice`` selects the venue trigger types."""
        client_order_id = order.client_order_id
        if client_order_id is None:
            raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
        if order.take_profit is not None or order.stop_loss is not None:
            raise UnsupportedOrderTypeError(
                "Aster order level take_profit/stop_loss attachments are not certified"
            )
        if order.position_id is not None:
            raise UnsupportedOrderTypeError("Aster order placement cannot target a position_id")
        if order.time_in_force not in (
            TimeInForce.GTC,
            TimeInForce.IOC,
            TimeInForce.FOK,
        ):
            raise UnsupportedOrderTypeError(
                f"Aster swap orders do not support time_in_force={order.time_in_force.value}"
            )

        trigger = order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
        params: dict[str, object] = {"clientOrderId": client_order_id}
        if trigger:
            if stop_price is None:
                raise InvalidOrderError("stop_price is required for stop orders")
            # CCXT maps triggerPrice to stopLossPrice and derives STOP_MARKET
            # for a market order or STOP for a limit order.
            params["triggerPrice"] = stop_price
        if order.reduce_only:
            params["reduceOnly"] = True

        if order.order_type in (OrderType.MARKET, OrderType.STOP):
            ccxt_type = "market"
            ccxt_price = None
        else:
            if price is None:
                raise InvalidOrderError("price is required for limit orders")
            ccxt_type = "limit"
            ccxt_price = price
            params["timeInForce"] = order.time_in_force.value

        return CcxtOrderRequest(
            symbol=symbol,
            order_type=ccxt_type,
            side="buy" if order.side is OrderSide.BUY else "sell",
            amount=amount,
            price=ccxt_price,
            params=params,
        )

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
        return super().translate_open_entry(
            entry, instrument=instrument, fallback_time=fallback_time
        )

    def translate_stream_order(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> OrderRecord | None:
        """Translate one streamed order, skipping owned protection legs."""
        if self._is_protection_leg(entry):
            return None
        return super().translate_stream_order(
            self._normalize_order_type(entry),
            instrument=instrument,
            fallback_time=fallback_time,
        )

    @staticmethod
    def _normalize_order_type(entry: Mapping[str, object]) -> Mapping[str, object]:
        raw = entry.get("type")
        mapped = _STREAM_ORDER_TYPES.get(raw) if isinstance(raw, str) else None
        if mapped is None or mapped == raw:
            return entry
        merged = dict(entry)
        merged["type"] = mapped
        return merged

    @staticmethod
    def _is_protection_leg(entry: Mapping[str, object]) -> bool:
        return aster_is_protection_id(entry_client_order_id(entry))

    def entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        """Whether an entry rests as a venue trigger order, not a plain order."""
        info = entry.get("info")
        if isinstance(info, Mapping):
            raw_type = info.get("origType") or info.get("type")
            if isinstance(raw_type, str) and raw_type.strip().upper() in _TRIGGER_ORDER_TYPES:
                return True
        return entry.get("triggerPrice") is not None

    def apply_position_identity(self, position: Position, entry: Mapping[str, object]) -> Position:
        """Return *position* with the synthesized ``<symbol>:<side>`` leg id."""
        if position.position_id is not None:
            return position
        symbol = entry.get("symbol")
        side = entry.get("side")
        if not isinstance(symbol, str) or not symbol.strip() or side not in ("long", "short"):
            return position
        return replace(position, position_id=f"{symbol.strip()}:{side}")

    def translate_stream_position(
        self,
        entry: Mapping[str, object],
        *,
        instrument: Instrument,
        fallback_time: datetime,
    ) -> Position:
        """Translate one ``ACCOUNT_UPDATE`` position row with a synthesized id.

        The push reports the absolute amount but no position id; identity is
        ``<symbol>:<side>`` like the REST path. ``parse_ws_position`` keeps
        ``side="both"`` on flat rows and derives long/short from the ``pa``
        sign only when it is non zero, so the side is resolved here first:
        non zero rows qualify by sign, flat rows reuse the last non zero
        side seen for the symbol. A flat row on a symbol with no remembered
        side keeps ``position_id`` unset and the stream deduplicator drops
        it — REST stays authoritative for closes.
        """
        symbol = entry.get("symbol")
        remembered = self._position_sides.get(symbol) if isinstance(symbol, str) else None
        normalized = self._normalize_stream_position(entry, remembered)
        position = parse_position(normalized, instrument=instrument, fallback_time=fallback_time)
        side = normalized.get("side")
        if position.quantity != 0 and isinstance(symbol, str) and side in ("long", "short"):
            self._position_sides[symbol] = str(side)
            if position.position_id is None:
                position = replace(position, position_id=f"{symbol}:{side}")
        elif position.quantity == 0 and remembered is not None and position.position_id is None:
            position = replace(position, position_id=f"{symbol}:{remembered}")
        return position

    @staticmethod
    def _normalize_stream_position(
        entry: Mapping[str, object], remembered: str | None
    ) -> Mapping[str, object]:
        """Resolve the ``both`` side ccxt leaves on flat ``ACCOUNT_UPDATE`` rows."""
        if entry.get("side") != "both":
            return entry
        info = entry.get("info")
        amount_raw = info.get("pa") if isinstance(info, Mapping) else None
        if amount_raw is None:
            amount_raw = entry.get("contracts")
        try:
            amount = as_decimal(amount_raw, field="position amount")
        except ValueError:
            amount = Decimal("0")
        if amount != 0:
            resolved = "short" if amount < 0 else "long"
        else:
            # Flat rows carry no direction; the remembered side qualifies
            # the synthesized id, and a placeholder keeps parse_position
            # happy when there is none (the id stays unset either way).
            resolved = remembered if remembered is not None else "long"
        merged = dict(entry)
        merged["side"] = resolved
        return merged

    def normalize_balance_response(self, response: Mapping[str, object]) -> Mapping[str, object]:
        """Rebuild the unified balance maps from the raw futures rows.

        The swap balance endpoint reports ``balance`` (wallet), ``availableBalance``
        (margin available, denominated per asset from the shared cross margin
        pool) and no ``locked`` field, so CCXT derives a negative ``used``.
        ``free`` keeps the venue available figure and ``used`` is clamped at
        zero; ``total`` is rebuilt as ``free + used`` so the
        ``parse_balances`` invariant holds — the same margin basis rebuild
        the BingX behavior applies.
        """
        info = response.get("info")
        rows = info if isinstance(info, list) else [info]
        free: dict[str, object] = {}
        used: dict[str, object] = {}
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            currency = row.get("asset")
            if not isinstance(currency, str) or not currency.strip():
                continue
            available = _decimal_or_none(row.get("availableBalance"))
            balance = _decimal_or_none(row.get("balance"))
            if available is None and balance is None:
                continue
            available = available if available is not None else Decimal("0")
            balance = balance if balance is not None else Decimal("0")
            locked = max(balance - available, Decimal("0"))
            free[currency] = str(available)
            used[currency] = str(locked)
        if not free:
            return response
        normalized = dict(response)
        normalized["free"] = free
        normalized["used"] = used
        totals: dict[str, object] = {}
        for code, free_value in free.items():
            try:
                total = as_decimal(free_value, field="free")
            except ValueError:
                continue
            used_value = used.get(code)
            if used_value is not None:
                try:
                    total += as_decimal(used_value, field="used")
                except ValueError:
                    continue
            totals[code] = str(total)
        normalized["total"] = totals
        return normalized

    # ------------------------------------------------------------------
    # Order operations
    # ------------------------------------------------------------------

    async def cancel_order(self, client: Any, client_order_id: str) -> OrderResult:
        """Cancel one order by client id; trigger legs share the same space."""
        adapter = self._adapter
        client = adapter._require_client()
        found = await self._find_entry(client, client_order_id)
        if found is None:
            raise OrderNotFoundError(client_order_id)
        order_id = found.get("id")
        symbol = found.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("Aster order lookup returned no symbol")
        if not isinstance(order_id, str) or not order_id.strip():
            raise PlatformError("Aster order lookup returned no order id")
        venue_id = client_order_id
        cancelled = await adapter._call(
            "cancel_order",
            lambda: client.cancel_order(order_id, symbol, {"clientOrderId": venue_id}),
        )
        adapter._order_refs.pop(client_order_id, None)
        if isinstance(cancelled, Mapping):
            result = self.parse_order_result(
                cancelled,
                client_order_id=client_order_id,
                fallback_time=datetime.now(UTC),
            )
            if result.status in _TERMINAL_STATUSES:
                return result
        entry = await self._find_entry(client, client_order_id)
        if entry is not None:
            return self.parse_order_result(
                entry,
                client_order_id=client_order_id,
                fallback_time=datetime.now(UTC),
            )
        if isinstance(cancelled, Mapping):
            return self.parse_order_result(
                cancelled,
                client_order_id=client_order_id,
                fallback_time=datetime.now(UTC),
            )
        raise OrderNotFoundError(
            f"Order {client_order_id} was cancelled but could not be re-queried"
        )

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        """Return one order by client id across every status."""
        client = self._adapter._require_client()
        entry = await self._find_entry(client, client_order_id)
        if entry is None:
            return None
        return self.parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through the order lookups."""
        adapter = self._adapter
        client = adapter._require_client()
        platform_id = context.platform_order_id or adapter._order_refs.get(context.client_order_id)
        entry = await self._find_entry(
            client,
            context.client_order_id,
            since=context.submitted_at,
            platform_id=platform_id,
        )
        if entry is not None:
            return adapter._resolution_for(entry, context.client_order_id)
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="Aster open order, order query, and history lookups returned no match",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a snapshot for one outstanding submission, if any."""
        adapter = self._adapter
        client = adapter._require_client()
        platform_id = context.platform_order_id or adapter._order_refs.get(context.client_order_id)
        entry = await self._find_entry(
            client,
            context.client_order_id,
            since=context.submitted_at,
            platform_id=platform_id,
        )
        if entry is None:
            return None
        echoed = entry_client_order_id(entry)
        if echoed is not None and echoed != context.client_order_id:
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id=_EXCHANGE_ID
        )

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def fetch_open_entries(self, client: Any) -> list[Mapping[str, object]]:
        """Return every working order; the venue lists them account wide."""
        response = await self._adapter._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(None, None, None, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_open_orders did not return a list")
        return [entry for entry in response if isinstance(entry, Mapping)]

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[Any]]:
        """Fetch private trades and group them by the order id they join to.

        ``userTrades`` pages by ``fromId`` on the trade id rather than an
        offset, so a full first page continues from the last trade id.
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
        trades = await self._trade_entries(client, since_ms=since_ms)
        if not trades:
            return {}

        id_map = {platform_id: cid for cid, platform_id in adapter._order_refs.items()}
        try:
            open_entries = await self.fetch_open_entries(client)
        except Exception:
            open_entries = []
        id_map.update(order_id_client_map(open_entries, exchange_id=_EXCHANGE_ID))
        unresolved = any(
            trade_client_order_id(trade, exchange_id=_EXCHANGE_ID) is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved:
            symbols: set[str] = set()
            for trade in trades:
                symbol = trade.get("symbol")
                if isinstance(symbol, str) and symbol:
                    symbols.add(symbol)
            for symbol in sorted(symbols):
                entries = await self._closed_entries(client, symbol, since_ms=since_ms)
                id_map.update(order_id_client_map(entries, exchange_id=_EXCHANGE_ID))
        return adapter._translate_fills(client, trades, id_map)

    async def _trade_entries(
        self, client: Any, *, since_ms: int | None
    ) -> list[Mapping[str, object]]:
        """Collect ``userTrades`` pages through the ``fromId`` cursor."""
        adapter = self._adapter
        collected: dict[str, Mapping[str, object]] = {}
        from_id: str | None = None
        for _ in range(MAX_PAGES):
            params: dict[str, object] = {}
            if from_id is not None:
                params["fromId"] = from_id

            async def fetch_trades(p: dict[str, object] = params) -> Any:
                return await client.fetch_my_trades(None, since_ms, _TRADES_PAGE_LIMIT, p)

            try:
                page = await adapter._call("fetch_my_trades", fetch_trades)
            except Exception:
                if collected:
                    # A later page failing (for example an unsupported
                    # ``fromId`` cursor) must not lose the pages already read.
                    break
                raise
            if not isinstance(page, (list, tuple)):
                raise PlatformError("CCXT fetch_my_trades did not return a list")
            entries = [entry for entry in page if isinstance(entry, Mapping)]
            if not entries:
                break
            added = 0
            for entry in entries:
                key = entry.get("id")
                key = str(key) if key is not None else repr(entry)
                if key not in collected:
                    collected[key] = entry
                    added += 1
            if len(entries) < _TRADES_PAGE_LIMIT or added == 0:
                break
            last_id = entries[-1].get("id")
            if last_id is None:
                break
            from_id = str(last_id)
        return list(collected.values())

    async def _closed_entries(
        self, client: Any, symbol: str, *, since_ms: int | None
    ) -> list[Mapping[str, object]]:
        """Return one symbol's order history for the fill join."""
        response = await self._adapter._call(
            "fetch_orders",
            lambda: client.fetch_orders(symbol, since_ms, _TRADES_PAGE_LIMIT, {}),
        )
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_orders did not return a list")
        return [entry for entry in response if isinstance(entry, Mapping)]

    # ------------------------------------------------------------------
    # Order lookup cascade
    # ------------------------------------------------------------------

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        *,
        since: datetime | None = None,
        platform_id: str | None = None,
    ) -> Mapping[str, object] | None:
        """Locate one order entry by client id across every read surface.

        Every private order endpoint except the account wide open order
        listing requires a symbol, so the cascade resolves it cheaply first:
        the session hint, the open order listing, the trade ledger for a
        known platform id, and only then a bounded per symbol history fan
        out.
        """
        adapter = self._adapter
        venue_id = client_order_id
        hint = adapter._order_hints.get(client_order_id)
        symbol = hint.symbol if hint is not None else None
        order_id = platform_id or adapter._order_refs.get(client_order_id)

        if symbol is not None:
            entry = await self._fetch_order_by_client_id(client, symbol, venue_id)
            if entry is not None:
                return entry

        try:
            open_entries = await adapter._call(
                "fetch_open_orders",
                lambda: client.fetch_open_orders(None, None, None, {}),
            )
        except Exception:
            open_entries = []
        if isinstance(open_entries, (list, tuple)):
            for entry in open_entries:
                if not isinstance(entry, Mapping):
                    continue
                if entry_client_order_id(entry) == venue_id or (
                    order_id is not None and entry.get("id") == order_id
                ):
                    return entry

        if symbol is None and order_id is not None:
            symbol = await self._symbol_for_order_id(client, order_id, since=since)
            if symbol is not None:
                entry = await self._fetch_order_by_id(client, symbol, order_id)
                if entry is not None:
                    return entry

        if symbol is None:
            symbol = await self._symbol_for_client_id(client, venue_id, since=since)
        if symbol is not None:
            entry = await self._fetch_order_by_client_id(client, symbol, venue_id)
            if entry is not None:
                return entry
            if order_id is not None:
                entry = await self._fetch_order_by_id(client, symbol, order_id)
                if entry is not None:
                    return entry
        return None

    async def _fetch_order_by_client_id(
        self, client: Any, symbol: str, client_order_id: str
    ) -> Mapping[str, object] | None:
        """Query one order by client id; the endpoint serves every status."""
        try:
            response = await self._adapter._call(
                "fetch_order",
                lambda: client.fetch_order(
                    client_order_id, symbol, {"clientOrderId": client_order_id}
                ),
            )
        except OrderNotFoundError:
            return None
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT fetch_order did not return an order mapping")
        return response

    async def _fetch_order_by_id(
        self, client: Any, symbol: str, order_id: str
    ) -> Mapping[str, object] | None:
        """Query one order by venue id; the endpoint serves every status."""
        try:
            response = await self._adapter._call(
                "fetch_order",
                lambda: client.fetch_order(order_id, symbol, {}),
            )
        except OrderNotFoundError:
            return None
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT fetch_order did not return an order mapping")
        return response

    async def _symbol_for_order_id(
        self, client: Any, order_id: str, *, since: datetime | None
    ) -> str | None:
        """Find the symbol a platform order id traded on via the trade ledger."""
        since_ms = (
            None
            if since is None
            else max(0, int(since.timestamp() * 1000) - FILL_LOOKBACK_MARGIN_MS)
        )
        try:
            trades = await self._trade_entries(client, since_ms=since_ms)
        except Exception:
            return None
        for trade in trades:
            if trade_order_id(trade) == order_id:
                symbol = trade.get("symbol")
                if isinstance(symbol, str) and symbol.strip():
                    return symbol
        return None

    async def _symbol_for_client_id(
        self, client: Any, client_order_id: str, *, since: datetime | None
    ) -> str | None:
        """Fan out order history over swap markets to find one client id."""
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            return None
        symbols = [
            str(market["symbol"])
            for market in markets.values()
            if isinstance(market, Mapping)
            and market.get("swap") is True
            and market.get("linear") is True
            and isinstance(market.get("symbol"), str)
        ]
        since_ms = (
            None if since is None else max(0, int(since.timestamp() * 1000) - _HISTORY_LOOKBACK_MS)
        )

        async def scan(symbol: str) -> Mapping[str, object] | None:
            try:
                entries = await self._closed_entries(client, symbol, since_ms=since_ms)
            except Exception:
                return None
            for entry in entries:
                if entry_client_order_id(entry) == client_order_id:
                    return entry
            return None

        for start in range(0, len(symbols), _HISTORY_FANOUT):
            batch = await asyncio.gather(
                *(scan(symbol) for symbol in symbols[start : start + _HISTORY_FANOUT])
            )
            for entry in batch:
                if entry is not None:
                    symbol = entry.get("symbol")
                    return symbol if isinstance(symbol, str) else None
        return None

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
        """Set or reprice protection on one Aster net position.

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
        current = self.read_protection(owned, parse_aster_protection_entry)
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
        parsed = self.read_protection(owned, parse_aster_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on one Aster net position.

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
        current = self.read_protection(owned, parse_aster_protection_entry)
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
        response = await self._adapter._call("fetch_positions", lambda: client.fetch_positions())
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
            and is_aster_protection_entry(entry, position_id=position_id)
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
                raise PlatformError("Aster protective order has no order id")
            if not isinstance(symbol, str) or not symbol.strip():
                raise PlatformError("Aster protective order has no symbol")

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
        the protective side from the order type — a sell ``STOP_MARKET``
        protects a long below market and a sell ``TAKE_PROFIT_MARKET``
        protects it above market, mirrored for shorts.
        """
        if take_profit_price is None and stop_loss_price is None:
            return
        if quantity == 0:
            raise PlatformError("a protective order needs a non zero position quantity")
        adapter = self._adapter
        amount = adapter._format_amount(client, symbol, abs(quantity))
        side = "sell" if quantity > 0 else "buy"
        take_profit_id, stop_loss_id = aster_protection_client_order_ids(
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
                "clientOrderId": leg_id,
                alias: leg_price,
                "reduceOnly": True,
            }
            working_type = aster_trigger_working_type(leg_basis)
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
    def _trigger_text(basis: TrailingBasis | None) -> str | None:
        """Return the venue ``workingType`` text hashed into a protection id."""
        if basis is None:
            return None
        return aster_trigger_working_type(basis)


def _position_id_for_entry(entry: Mapping[str, object]) -> str | None:
    """Return the synthesized position id one normalized entry carries."""
    symbol = entry.get("symbol")
    side = entry.get("side")
    if not isinstance(symbol, str) or not symbol.strip() or side not in ("long", "short"):
        return None
    return f"{symbol.strip()}:{side}"


def _decimal_or_none(value: object) -> Decimal | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        return as_decimal(value, field="balance")
    except ValueError:
        return None
