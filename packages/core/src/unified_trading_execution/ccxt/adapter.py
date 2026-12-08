"""CCXT adapter base for reviewed exchange profiles.

The adapter constructs an exchange client only under a reviewed profile. All
lifecycle decisions happen before the vendor SDK is imported: an unreviewed
exchange, market type, environment, account mode, or region fails in the
constructor, so a client with credentials is never built for a denied profile.

The vendor SDK is imported lazily inside :meth:`CcxtAdapter.connect` so that a
core install without the ``ccxt`` extra can still import this module.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from importlib import import_module
from types import ModuleType
from typing import Any

from uuid_extensions import uuid7

from unified_trading_execution.adapter import (
    Adapter,
    MarketDataCapability,
    PositionProtectionCapability,
    RateLimits,
)
from unified_trading_execution.ccxt.capabilities import (
    CcxtCapabilityMatrix,
    build_capability_matrix,
)
from unified_trading_execution.ccxt.config import CcxtConfig
from unified_trading_execution.ccxt.errors import map_ccxt_error
from unified_trading_execution.ccxt.market_data import (
    candle_seconds,
    earliest_ohlcv_ms,
    ohlcv_key,
    parse_ohlcv,
    parse_ticker,
    supported_timeframes,
)
from unified_trading_execution.ccxt.markets import (
    instrument_from_market,
    parse_instrument_spec,
    resolve_market,
)
from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.ccxt.orders import (
    build_order_request,
    entry_client_order_id,
    is_same_client_order_id,
    parse_order_result,
    to_bitget_client_order_id,
    to_kraken_client_order_id,
    to_okx_client_order_id,
)
from unified_trading_execution.ccxt.positions import (
    apply_bitget_position_identity,
    bitget_position_leg_id,
    parse_balances,
    parse_position,
)
from unified_trading_execution.ccxt.profiles import (
    DEFAULT_PROFILE_REGISTRY,
    CcxtEnvironment,
    CcxtMarketType,
    CcxtProfileRegistry,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.ccxt.protection import (
    OkxProtectionOrder,
    ParsedProtection,
    bitget_protection_plan_type,
    build_bitget_position_tpsl_request,
    build_bitget_uta_position_tpsl_request,
    build_okx_protection_order,
    is_bitget_protection_entry,
    is_okx_protection_entry,
    parse_bitget_protection_entry,
    parse_okx_protection_entry,
)
from unified_trading_execution.ccxt.rate_limits import CcxtRateLimitTracker
from unified_trading_execution.ccxt.reconciliation import (
    FILL_LOOKBACK_MARGIN_MS,
    MAX_PAGES,
    PAGE_SIZE,
    fetch_pages,
    fill_client_order_id,
    linked_algo_client_map,
    order_id_client_map,
    to_platform_order_snapshot,
    trade_client_order_id,
    trade_order_id,
    translate_open_order,
    translate_trade,
)
from unified_trading_execution.ccxt.streams import (
    StreamChannel,
    StreamDeduplicator,
    StreamSupervisor,
    balances_from_stream,
    fill_from_stream,
    mapping_entries,
    order_from_stream,
    position_from_stream,
    utc_now,
)
from unified_trading_execution.errors import (
    InvalidOrderError,
    InvalidSymbolError,
    OrderNotFoundError,
    PlatformConnectionError,
    PlatformError,
    RateLimitError,
    UnsupportedOrderTypeError,
    UnsupportedProfileError,
)
from unified_trading_execution.events import (
    BalanceUpdateEvent,
    ConnectionStateEvent,
    EventBus,
    FillEvent,
    OrderStatusEvent,
    PositionUpdateEvent,
)
from unified_trading_execution.trailing.types import CandleTimeframe, TrailingBasis
from unified_trading_execution.types.enums import AssetClass, OrderStatus, OrderType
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

logger = logging.getLogger(__name__)

_SUPPORTED_ORDER_TYPES = frozenset(
    {
        OrderType.MARKET,
        OrderType.LIMIT,
        OrderType.STOP,
        OrderType.STOP_LIMIT,
    }
)

# Recovery looks back before the recorded submission time to absorb clock skew
# between the host and the venue.
_CLOSED_LOOKUP_MARGIN_MS = 3_600_000

# OKX serves regular order history for the last seven days. A lookup that found
# nothing cannot claim absence for a submission older than that window.
_OKX_HISTORY_WINDOW = timedelta(days=7)

# Bitget order history reaches back much further than OKX, but an unbounded
# account wide scan is still capped to the same conservative window.
_BITGET_HISTORY_WINDOW = timedelta(days=7)

# OKX reports algo orders under these raw ordType values; only ``trigger`` is a
# user stop order, the rest are attached protection the profile does not model.
_OKX_ALGO_ORDER_TYPES = frozenset(
    {"trigger", "conditional", "oco", "move_order_stop", "iceberg", "twap"}
)

# The OKX fills history and orders history endpoints cap ``limit`` at 100. CCXT's
# ``fetch_paginated_call_dynamic`` defaults ``maxEntriesPerRequest`` to 1000 when
# it is omitted, and the venue then rejects the request with 51000. Pin the cap
# explicitly so dynamic pagination never asks for more than the venue allows.
_OKX_MAX_ENTRIES_PER_REQUEST = 100

# Bitget order, plan order, and trade history endpoints reject ``limit > 100``
# with code 40020. CCXT's ``fetch_paginated_call_dynamic`` defaults
# ``maxEntriesPerRequest`` to 1000 when it is omitted, so the cap is pinned
# explicitly on every paginated Bitget read.
_BITGET_MAX_ENTRIES_PER_REQUEST = 100

# A replaced protective order must be gone from the venue before its
# replacement is placed, or the position briefly carries two triggers. Cancel
# confirmation polls the owned set before giving up. OKX algo listings are
# eventually consistent, so a freshly cancelled order can linger for a couple of
# seconds; the window is sized to tolerate that before refusing to replace.
_PROTECTION_CANCEL_ATTEMPTS = 10
_PROTECTION_CANCEL_INTERVAL_SECONDS = 0.5

OHLCV_PAGE_SIZE = 500
MAX_OHLCV_PAGES = 20


@dataclass(frozen=True, slots=True)
class _OrderHint:
    """Submission facts that a venue echo does not always repeat.

    OKX lookups need the market symbol and whether the order lives on the algo
    endpoint. The adapter remembers both from submission or from the listing
    that returned the order, so a later lookup does not have to scan every
    market.
    """

    symbol: str
    trigger: bool


def _require_market_trigger(
    attachment: TpSlAttachment | None,
    field: str,
) -> None:
    """Reject a limit execution price on a protection attachment.

    Certified profiles place protection that executes at market on trigger,
    so a limit price cannot be expressed and is refused before any venue call.
    """
    if attachment is not None and attachment.limit_price is not None:
        raise ValueError(
            "position protection supports only market execution on trigger; "
            f"{field} must not set limit_price"
        )


def _signed_position_quantity(entry: Mapping[str, object]) -> Decimal:
    """Return the position quantity with the sign of its side."""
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


def _okx_margin_mode(entry: Mapping[str, object]) -> str | None:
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


class CcxtAdapter(Adapter):
    """Adapter for one exact reviewed CCXT exchange profile.

    Construction resolves the configured profile through the registry and
    raises :class:`UnsupportedProfileError` when the tuple is unknown, denied,
    or outside the configured account mode and region. Order mapping is
    certified for Kraken spot and OKX linear swaps today; amendment stays
    limited to Kraken spot until another venue mapping is reviewed.
    """

    def __init__(
        self,
        config: CcxtConfig,
        *,
        event_bus: EventBus | None = None,
        profile_registry: CcxtProfileRegistry = DEFAULT_PROFILE_REGISTRY,
    ) -> None:
        self._config = config
        self._profile: ProfileCertification = profile_registry.resolve(
            config.profile_key,
            account_mode=config.account_mode,
            region=config.region,
        )
        self._event_bus = event_bus if event_bus is not None else EventBus()
        self._connected = False
        self._lifecycle_lock = asyncio.Lock()
        self._client: Any | None = None
        self._rate_limit_tracker = CcxtRateLimitTracker(rate_limit_ms=0.0)
        self._instrument_spec_cache: dict[tuple[Instrument, str | None], InstrumentSpec] = {}
        self._order_refs: dict[str, str] = {}
        self._order_hints: dict[str, _OrderHint] = {}
        self._streams: StreamSupervisor | None = None
        self._stream_dedup = StreamDeduplicator()
        self._stream_order_ids: dict[str, str] = {}
        self._stream_lost_at: datetime | None = None

    # ------------------------------------------------------------------
    # Identity
    # ------------------------------------------------------------------

    @property
    def platform_name(self) -> str:
        """Return the adapter family name; the account label names the venue."""
        return "ccxt"

    @property
    def account_id(self) -> str:
        """Return a stable, non secret label for this exact profile.

        A configured value wins. Otherwise the label names the venue, market
        type, subtype, and environment, plus a short key fingerprint or
        ``public``. The API key itself is never returned or logged.
        """
        if self._config.account_id is not None:
            return self._config.account_id

        profile = self._config.profile_key
        parts = [profile.exchange_id, profile.market_type.value]
        if profile.subtype is not None:
            parts.append(profile.subtype)
        if profile.environment is not CcxtEnvironment.LIVE:
            parts.append(profile.environment.value)
        if self._config.has_credentials:
            digest = hashlib.sha256(self._config.api_key.encode("utf-8")).hexdigest()[:16]
            parts.append(digest)
        else:
            parts.append("public")
        return "-".join(parts)

    @property
    def profile(self) -> ProfileCertification:
        """The reviewed profile this adapter was constructed for."""
        return self._profile

    @property
    def is_connected(self) -> bool:
        """Whether a constructed client has finished loading markets."""
        return self._connected

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    async def connect(self) -> None:
        """Construct the client, select the environment, and load markets.

        The profile was resolved in the constructor. Environment selection
        happens before ``load_markets`` and before any authenticated request.
        Any failure after construction closes the client and raises
        :class:`PlatformConnectionError`; no client is retained.
        """
        async with self._lifecycle_lock:
            if self._connected:
                return
            if self._client is not None:
                raise PlatformConnectionError(
                    "CCXT adapter has an unclosed client; disconnect before reconnecting"
                )

            factory = self._exchange_factory()
            try:
                client = factory(self._client_parameters())
            except Exception as exc:
                raise PlatformConnectionError(
                    f"Failed to construct CCXT client for {self._config.exchange_id!r}: "
                    f"{type(exc).__name__}"
                ) from exc

            try:
                self._apply_environment(client)
                await client.load_markets()
            except asyncio.CancelledError:
                await self._close_client_quietly(client)
                raise
            except PlatformConnectionError:
                await self._close_client_quietly(client)
                raise
            except Exception as exc:
                await self._close_client_quietly(client)
                raise PlatformConnectionError(
                    f"Failed to initialize CCXT client for {self._config.exchange_id!r}: "
                    f"{type(exc).__name__}"
                ) from exc

            self._client = client
            self._connected = True
            self._rate_limit_tracker = CcxtRateLimitTracker(
                rate_limit_ms=float(getattr(client, "rateLimit", 0) or 0)
            )
            self._instrument_spec_cache.clear()
            self._order_refs.clear()
            self._order_hints.clear()
            self._stream_order_ids.clear()
            self._publish_connection_state(True)
            await self._start_streams(client)

    async def disconnect(self) -> None:
        """Close the CCXT client and publish disconnection.

        A close failure raises after the client is marked disconnected so the
        caller can retry; the client reference is kept for that retry.
        """
        async with self._lifecycle_lock:
            client = self._client
            if client is None:
                if self._connected:
                    raise PlatformConnectionError(
                        "CCXT adapter is marked connected without an active client"
                    )
                return

            await self._stop_streams()
            was_connected = self._connected
            self._connected = False
            if was_connected:
                self._publish_connection_state(False)

            try:
                await client.close()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                raise PlatformConnectionError(
                    f"Failed to close CCXT client for {self._config.exchange_id!r}: "
                    f"{type(exc).__name__}"
                ) from exc

            self._client = None
            self._rate_limit_tracker = CcxtRateLimitTracker(rate_limit_ms=0.0)
            self._instrument_spec_cache.clear()
            self._order_refs.clear()
            self._order_hints.clear()
            self._stream_order_ids.clear()
            self._stream_lost_at = None

    # ------------------------------------------------------------------
    # Capabilities and market metadata
    # ------------------------------------------------------------------

    def supported_order_types(self) -> frozenset[OrderType]:
        """Return the order types this profile can accept.

        A Bitget account can place generic trigger orders only when it is
        confirmed classic. A UTA account, or an account whose type is not
        configured, must not advertise them because the guard refuses them.
        """
        if self._is_bitget and self._config.options.get("uta") is not False:
            return _SUPPORTED_ORDER_TYPES - {OrderType.STOP, OrderType.STOP_LIMIT}
        return _SUPPORTED_ORDER_TYPES

    async def fetch_instrument_spec(self, instrument: Instrument) -> InstrumentSpec:
        """Map the instrument's CCXT market rules to an :class:`InstrumentSpec`.

        Markets are loaded during :meth:`connect`. Resolution is exact and
        rejects unknown, inactive, and ambiguous markets; the result is cached
        for the life of the connection.
        """
        client = self._require_client()
        cache_key = (instrument, instrument.platform_symbol)
        cached = self._instrument_spec_cache.get(cache_key)
        if cached is not None:
            return cached

        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            raise PlatformConnectionError("CCXT markets are not loaded; reconnect the adapter")
        profile = self._config.profile_key
        market = resolve_market(
            instrument,
            markets,
            market_type=profile.market_type,
            subtype=profile.subtype,
        )
        spec = parse_instrument_spec(
            market,
            precision_mode=getattr(client, "precisionMode", None),
            market_type=profile.market_type,
        )
        self._instrument_spec_cache[cache_key] = spec
        return spec

    async def get_rate_limits(self) -> RateLimits:
        """Return the adapter's conservative view of its venue budget."""
        return self._rate_limit_tracker.snapshot()

    # ------------------------------------------------------------------
    # Order operations (Kraken spot)
    # ------------------------------------------------------------------

    async def place_order(self, order: UnifiedOrder) -> OrderResult:
        """Translate and submit an order for the certified profile.

        The connected client formats the numbers through its own precision
        helpers, so the venue receives strings and no float reaches the wire.
        The request is not retried here; an ambiguous failure surfaces as an
        error and resolution belongs to core.
        """
        client = self._require_client()
        if (
            self._is_bitget
            and order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT)
            and self._bitget_uses_uta()
        ):
            raise UnsupportedOrderTypeError(
                "Bitget UTA does not support generic STOP/STOP_LIMIT through CCXT "
                "create_order; refusing to send triggerPrice as a regular order"
            )
        client_order_id = order.client_order_id
        if client_order_id is None:
            raise InvalidOrderError("Core must assign client_order_id before CCXT order placement")
        profile = self._config.profile_key
        symbol = self._order_symbol(client, order.instrument)
        amount = self._format_amount(client, symbol, order.quantity)
        price = self._format_price(client, symbol, order.price) if order.price is not None else None
        stop_price = (
            self._format_price(client, symbol, order.stop_price)
            if order.stop_price is not None
            else None
        )
        request = build_order_request(
            order,
            exchange_id=profile.exchange_id,
            market_type=profile.market_type,
            symbol=symbol,
            amount=amount,
            price=price,
            stop_price=stop_price,
            subtype=profile.subtype,
        )
        submitted_at = datetime.now(UTC)
        response = await self._call(
            "place_order",
            lambda: client.create_order(
                request.symbol,
                request.order_type,
                request.side,
                request.amount,
                request.price,
                request.params,
            ),
        )
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT create_order response is not an order mapping")
        result = parse_order_result(
            response,
            client_order_id=client_order_id,
            fallback_time=submitted_at,
            exchange_id=profile.exchange_id,
        )
        if result.platform_order_id is not None:
            self._order_refs[client_order_id] = result.platform_order_id
        self._order_hints[client_order_id] = _OrderHint(
            symbol=symbol,
            trigger=order.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
        )
        return result

    def _bitget_uses_uta(self) -> bool:
        """Return the configured Bitget account type.

        CCXT's own detection catches a failed settings probe and caches the
        result as a classic account, so reading the client options would make a
        failed probe indistinguishable from a real classic account. Only an
        explicit value in the adapter configuration is accepted. An unknown
        account type fails closed instead of forwarding a trigger as a regular
        order.
        """
        uta_option = self._config.options.get("uta")
        if isinstance(uta_option, bool):
            return uta_option
        raise PlatformError(
            "Bitget account type is not configured; set options['uta'] to True "
            "or False before placing trigger orders"
        )

    def _bitget_client_filter_supported(self) -> bool:
        """Whether Bitget filters a listing by client order id for this account.

        The UTA order and strategy listings ignore the filter and forward the
        field to the venue as an unknown parameter, so it is sent only for a
        confirmed classic account.
        """
        return self._config.options.get("uta") is False

    async def modify_order(self, modification: OrderModification) -> OrderResult:
        """Amend a resting Kraken spot limit order.

        Only price and quantity changes are supported; stop price and attached
        take profit or stop loss are rejected. The current order is fetched
        first and must still be unfilled and open, so a fill race cannot turn an
        amendment into a different order. No other profile certifies amendment,
        so an OKX order is rejected before any venue call.
        """
        if self._exchange_id != "kraken":
            raise UnsupportedOrderTypeError(
                f"CCXT {self._exchange_id!r} order modification is not certified"
            )
        if (
            modification.stop_price is not None
            or modification.take_profit is not None
            or modification.stop_loss is not None
        ):
            raise UnsupportedOrderTypeError(
                "Kraken spot only supports price and quantity order modification"
            )
        client = self._require_client()
        venue_id = to_kraken_client_order_id(modification.client_order_id)
        entry = await self._find_entry(client, modification.client_order_id, venue_id)
        if entry is None:
            raise OrderNotFoundError(modification.client_order_id)
        self._require_plain_limit_order(entry)
        current = parse_order_result(
            entry,
            client_order_id=modification.client_order_id,
            fallback_time=datetime.now(UTC),
            exchange_id="kraken",
        )
        if current.status is not OrderStatus.OPEN or current.filled_quantity != 0:
            raise UnsupportedOrderTypeError(
                "Kraken spot can only amend an unfilled resting limit order"
            )
        platform_id = current.platform_order_id
        symbol = entry.get("symbol")
        side = entry.get("side")
        if platform_id is None:
            raise PlatformError("CCXT order lookup returned no platform id")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("CCXT order lookup returned no symbol")
        if side not in ("buy", "sell"):
            raise PlatformError("CCXT order lookup returned an invalid side")
        amount = (
            self._format_amount(client, symbol, modification.quantity)
            if modification.quantity is not None
            else None
        )
        price = (
            self._format_price(client, symbol, modification.price)
            if modification.price is not None
            else None
        )
        await self._call(
            "modify_order",
            lambda: client.edit_order(
                platform_id,
                symbol,
                "limit",
                side,
                amount,
                price,
                {"clientOrderId": venue_id},
            ),
        )
        result = await self.get_order_by_client_id(modification.client_order_id)
        if result is None:
            raise OrderNotFoundError(
                f"Order {modification.client_order_id} was amended but could not be re-queried"
            )
        if result.platform_order_id is not None:
            self._order_refs[modification.client_order_id] = result.platform_order_id
        return result

    async def cancel_order(self, client_order_id: str) -> OrderResult:
        """Cancel one order by its client order ID.

        Kraken cancels by ``cl_ord_id`` directly. OKX needs the market symbol
        and whether the order is a trigger order, which the adapter remembers
        from submission or reads from the listing. The order is re-queried after
        the cancel so the returned state carries the venue's own fill values.
        """
        client = self._require_client()
        if self._is_okx:
            return await self._cancel_okx_order(client, client_order_id)
        if self._is_bitget:
            return await self._cancel_bitget_order(client, client_order_id)
        venue_id = to_kraken_client_order_id(client_order_id)
        await self._call(
            "cancel_order",
            lambda: client.cancel_order(venue_id, None, {"clientOrderId": venue_id}),
        )
        self._order_refs.pop(client_order_id, None)
        result = await self.get_order_by_client_id(client_order_id)
        if result is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        return result

    async def get_order_by_client_id(self, client_order_id: str) -> OrderResult | None:
        """Return one order by client order ID, or ``None``."""
        client = self._require_client()
        if self._is_okx:
            venue_id = to_okx_client_order_id(client_order_id)
            entry = await self._okx_find_entry(
                client,
                client_order_id,
                venue_id,
                hint=self._order_hints.get(client_order_id),
            )
            if entry is None:
                return None
            return parse_order_result(
                entry,
                client_order_id=client_order_id,
                fallback_time=datetime.now(UTC),
                exchange_id="okx",
            )
        if self._is_bitget:
            venue_id = to_bitget_client_order_id(client_order_id)
            entry = await self._bitget_find_entry(
                client,
                client_order_id,
                venue_id,
                hint=self._order_hints.get(client_order_id),
            )
            if entry is None:
                return None
            return parse_order_result(
                entry,
                client_order_id=client_order_id,
                fallback_time=datetime.now(UTC),
                exchange_id="bitget",
            )
        venue_id = to_kraken_client_order_id(client_order_id)
        entry = await self._find_entry(client, client_order_id, venue_id)
        if entry is None:
            return None
        return parse_order_result(
            entry,
            client_order_id=client_order_id,
            fallback_time=datetime.now(UTC),
            exchange_id="kraken",
        )

    async def recover_order(self, context: OrderRecoveryContext) -> OrderResolution:
        """Resolve an outstanding submission through Kraken's own lookups.

        A known platform ID is queried directly. Otherwise the order is sought
        by client order ID among open orders and then recent closed orders.
        Only when both lookups complete without a match is the outcome
        reported as authoritative absence.
        """
        client = self._require_client()
        if self._is_okx:
            return await self._recover_okx_order(client, context)
        if self._is_bitget:
            return await self._recover_bitget_order(client, context)
        venue_id = to_kraken_client_order_id(context.client_order_id)
        platform_id = context.platform_order_id or self._order_refs.get(context.client_order_id)
        if platform_id is not None:
            entry = await self._fetch_entry_by_id(client, platform_id)
            if entry is not None:
                echoed = entry_client_order_id(entry, exchange_id="kraken")
                if echoed is not None and not is_same_client_order_id(
                    echoed, venue_id, exchange_id="kraken"
                ):
                    return OrderResolution(
                        kind=OrderResolutionKind.INDETERMINATE,
                        detail="Kraken order id resolved to a different client order id",
                    )
                return self._resolution_for(entry, context.client_order_id)
        open_entry = await self._fetch_open_entry(client, venue_id)
        if open_entry is not None:
            return self._resolution_for(open_entry, context.client_order_id)
        closed_entry = await self._fetch_closed_entry(client, venue_id, since=context.submitted_at)
        if closed_entry is not None:
            return self._resolution_for(closed_entry, context.client_order_id)
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="Kraken open and closed lookups returned no matching order",
        )

    async def fetch_platform_order_snapshot(
        self, context: OrderRecoveryContext
    ) -> PlatformOrderSnapshot | None:
        """Return a venue order snapshot for one outstanding submission.

        Core calls this only after :meth:`recover_order` reports the outcome as
        indeterminate. ``None`` means no additional evidence. A snapshot is
        returned only for an order whose echoed client order id proves it is
        this submission.
        """
        client = self._require_client()
        if self._is_okx:
            return await self._snapshot_okx_order(client, context)
        if self._is_bitget:
            return await self._snapshot_bitget_order(client, context)
        venue_id = to_kraken_client_order_id(context.client_order_id)
        platform_id = context.platform_order_id or self._order_refs.get(context.client_order_id)

        entry: Mapping[str, object] | None = None
        if platform_id is not None:
            entry = await self._fetch_entry_by_id(client, platform_id)
        if entry is None:
            entry = await self._fetch_open_entry(client, venue_id)
        if entry is None:
            entry = await self._fetch_closed_entry(client, venue_id, since=context.submitted_at)
        if entry is None:
            return None
        echoed = entry_client_order_id(entry, exchange_id="kraken")
        if echoed is not None and not is_same_client_order_id(
            echoed, venue_id, exchange_id="kraken"
        ):
            return None
        return to_platform_order_snapshot(
            entry, fallback_time=datetime.now(UTC), exchange_id="kraken"
        )

    # ------------------------------------------------------------------
    # Account state and reconciliation data
    # ------------------------------------------------------------------

    async def fetch_positions(self) -> list[Position]:
        """Fetch open position legs as reported by the venue.

        Spot holdings have no position concept: they carry no entry price or
        position lifetime, and are reconciled through :meth:`fetch_balances`
        instead. A derivatives profile maps one entry per venue leg and never
        combines a hedged pair.
        """
        client = self._require_client()
        if self._config.profile_key.market_type is CcxtMarketType.SPOT:
            return []

        if self._is_okx:
            # OKX requires an instrument family and does not default to the
            # configured swap type for this endpoint.
            response = await self._call(
                "fetch_positions",
                lambda: client.fetch_positions(None, {"instType": self._okx_inst_type()}),
            )
        elif self._is_bitget:
            # Bitget scopes positions by product type; a linear profile covers
            # both USDT and USDC margined futures.
            entries: list[object] = []
            for product_type in self._bitget_product_types():

                def fetch_page(pt: str = product_type) -> Any:
                    return client.fetch_positions(None, {"productType": pt})

                page = await self._call("fetch_positions", fetch_page)
                if not isinstance(page, (list, tuple)):
                    raise PlatformError("CCXT fetch_positions did not return a list")
                entries.extend(page)
            response = entries
        else:
            response = await self._call("fetch_positions", lambda: client.fetch_positions())
        if not isinstance(response, (list, tuple)):
            raise PlatformError("CCXT fetch_positions did not return a list")

        positions: list[Position] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError("CCXT positions response contains a non mapping entry")
            instrument = self._instrument_for_symbol(client, entry.get("symbol"))
            if instrument is None:
                logger.warning("Skipping CCXT position for unmapped symbol %r", entry.get("symbol"))
                continue
            try:
                position = parse_position(
                    entry, instrument=instrument, fallback_time=datetime.now(UTC)
                )
            except PlatformError:
                logger.exception("Skipping malformed CCXT position entry: %s", entry)
                continue
            if self._is_bitget:
                # UTA payloads carry no position id; derive the lifetime
                # qualified leg id and the real open time from createdTime.
                position = apply_bitget_position_identity(position, entry)
            if position.quantity != 0:
                positions.append(position)
        return positions

    # ------------------------------------------------------------------
    # Position protection (OKX linear swaps, net mode)
    # ------------------------------------------------------------------

    def position_protection_capability(
        self, instrument: Instrument
    ) -> PositionProtectionCapability:
        """Declare static TP/SL for certified linear swap profiles in net mode.

        OKX expresses protection as owned algo orders. Bitget uses Classic
        position TPSL plans or UTA TPSL strategy orders, so protection is
        offered only where the venue accepts whole-position market-on-trigger
        orders: linear swaps, net account mode. Other profiles keep the base
        capability.
        """
        if not (
            self._supports_okx_protection(instrument)
            or self._supports_bitget_protection(instrument)
        ):
            return super().position_protection_capability(instrument)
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
        """Set or reprice protection on one OKX net position.

        The two sides live in owned ``conditional`` or ``oco`` algo orders.
        A side the caller does not mention keeps its price and trigger type,
        so a stop reprices without dropping a standing take profit. Every owned
        order is cancelled and confirmed gone before the replacement is placed.
        Only market execution on trigger is supported; a limit price is
        rejected before any venue call.
        """
        if take_profit is None and stop_loss is None:
            raise ValueError("at least one of take_profit or stop_loss is required")
        _require_market_trigger(take_profit, "take_profit")
        _require_market_trigger(stop_loss, "stop_loss")
        if self._is_bitget_protection_profile(instrument):
            return await self._modify_bitget_position_tpsl(
                instrument,
                position_id,
                take_profit=take_profit,
                stop_loss=stop_loss,
                trigger_basis=trigger_basis,
            )
        if not self._is_okx_protection_profile(instrument):
            raise NotImplementedError(
                f"{self.platform_name} does not support modifying TP/SL on open positions"
            )
        client = self._require_client()
        symbol = self._order_symbol(client, instrument)
        entry = await self._okx_position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or _signed_position_quantity(entry) == 0:
            await self._okx_clear_owned(client, symbol=symbol, position_id=position_id)
            raise OrderNotFoundError(position_id)
        quantity = _signed_position_quantity(entry)

        owned = await self._okx_protection_entries(client, symbol=symbol, position_id=position_id)
        current = self._read_protection(owned, parse_okx_protection_entry)
        take_profit_price = self._merged_protection_price(
            client, symbol, take_profit, current.take_profit
        )
        stop_loss_price = self._merged_protection_price(
            client, symbol, stop_loss, current.stop_loss
        )
        take_profit_basis = trigger_basis if take_profit is not None else current.take_profit_basis
        stop_loss_basis = trigger_basis if stop_loss is not None else current.stop_loss_basis

        await self._validate_protection_prices(
            instrument,
            quantity,
            take_profit=take_profit if take_profit is not None else current.take_profit,
            stop_loss=stop_loss if stop_loss is not None else current.stop_loss,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )
        await self._okx_cancel_entries(client, owned)
        await self._await_okx_protection_cancelled(client, symbol=symbol, position_id=position_id)
        request = build_okx_protection_order(
            position_id=position_id,
            symbol=symbol,
            quantity=quantity,
            amount=self._format_amount(client, symbol, abs(quantity)),
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
            margin_mode=_okx_margin_mode(entry),
        )
        await self._okx_place_protection(client, request)

    async def get_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read protection from the owned OKX algo orders for one position.

        Returns ``None`` when the leg is absent or flat. Two owned orders that
        claim the same side are reported as a venue inconsistency rather than
        silently choosing one.
        """
        if self._is_bitget_protection_profile(instrument):
            return await self._get_bitget_position_tpsl(instrument, position_id)
        if not self._is_okx_protection_profile(instrument):
            raise NotImplementedError(
                f"{self.platform_name} does not support reading TP/SL on open positions"
            )
        client = self._require_client()
        symbol = self._order_symbol(client, instrument)
        entry = await self._okx_position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or _signed_position_quantity(entry) == 0:
            return None
        owned = await self._okx_protection_entries(client, symbol=symbol, position_id=position_id)
        parsed = self._read_protection(owned, parse_okx_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def clear_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool = False,
        stop_loss: bool = False,
    ) -> None:
        """Clear the named protection sides on one OKX net position.

        Only the named sides are removed. When an owned ``oco`` carries a
        named side plus one the caller keeps and the position is still open,
        the kept side is re-placed as a ``conditional`` order. A flat position
        cancels every owned order and re-places nothing; no owned orders is a
        no-op.
        """
        if not take_profit and not stop_loss:
            raise ValueError("at least one of take_profit or stop_loss must be true")
        if self._is_bitget_protection_profile(instrument):
            return await self._clear_bitget_position_tpsl(
                instrument,
                position_id,
                take_profit=take_profit,
                stop_loss=stop_loss,
            )
        if not self._is_okx_protection_profile(instrument):
            raise NotImplementedError(
                f"{self.platform_name} does not support clearing TP/SL on open positions"
            )
        client = self._require_client()
        symbol = self._order_symbol(client, instrument)
        owned = await self._okx_protection_entries(client, symbol=symbol, position_id=position_id)
        if not owned:
            return
        current = self._read_protection(owned, parse_okx_protection_entry)
        clear_take_profit = take_profit and current.take_profit is not None
        clear_stop_loss = stop_loss and current.stop_loss is not None
        if not clear_take_profit and not clear_stop_loss:
            return
        remaining_take_profit = None if clear_take_profit else current.take_profit
        remaining_stop_loss = None if clear_stop_loss else current.stop_loss
        remaining_take_profit_basis = None if clear_take_profit else current.take_profit_basis
        remaining_stop_loss_basis = None if clear_stop_loss else current.stop_loss_basis

        entry = await self._okx_position_entry(client, symbol=symbol, position_id=position_id)
        flat = entry is None or _signed_position_quantity(entry) == 0
        if not flat:
            assert entry is not None
            await self._validate_protection_prices(
                instrument,
                _signed_position_quantity(entry),
                take_profit=remaining_take_profit,
                stop_loss=remaining_stop_loss,
                take_profit_basis=remaining_take_profit_basis,
                stop_loss_basis=remaining_stop_loss_basis,
            )

        await self._okx_cancel_entries(client, owned)
        await self._await_okx_protection_cancelled(client, symbol=symbol, position_id=position_id)
        if flat or (remaining_take_profit is None and remaining_stop_loss is None):
            return
        assert entry is not None
        quantity = _signed_position_quantity(entry)
        request = build_okx_protection_order(
            position_id=position_id,
            symbol=symbol,
            quantity=quantity,
            amount=self._format_amount(client, symbol, abs(quantity)),
            take_profit_price=self._protection_price(client, symbol, remaining_take_profit),
            stop_loss_price=self._protection_price(client, symbol, remaining_stop_loss),
            take_profit_basis=remaining_take_profit_basis,
            stop_loss_basis=remaining_stop_loss_basis,
            margin_mode=_okx_margin_mode(entry),
        )
        await self._okx_place_protection(client, request)

    async def fetch_balances(self) -> dict[str, Balance]:
        """Fetch every currency balance, keyed by currency."""
        client = self._require_client()
        response = await self._call("fetch_balance", lambda: client.fetch_balance())
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT fetch_balance did not return a mapping")
        return parse_balances(response, updated_at=datetime.now(UTC))

    async def fetch_open_orders(self) -> dict[str, OrderRecord]:
        """Fetch every open order, keyed by client order id where it round trips.

        An order the venue reports without a client order id is keyed under a
        namespaced venue id so core's orphan policy sees it instead of losing
        it. A protection order this profile cannot represent is skipped and
        logged; it is never imported as a user order.
        """
        client = self._require_client()
        if self._is_okx:
            entries: list[Mapping[str, object]] = await self._okx_open_entries(
                client, trigger=False
            )
            entries.extend(await self._okx_open_entries(client, trigger=True))
        elif self._is_bitget:
            entries = []
            for product_type in self._bitget_product_types():
                entries.extend(
                    await self._bitget_open_entries(
                        client, trigger=False, product_type=product_type
                    )
                )
                entries.extend(
                    await self._bitget_open_entries(client, trigger=True, product_type=product_type)
                )
        else:
            entries = await fetch_pages(
                lambda offset: self._call(
                    "fetch_open_orders",
                    lambda: client.fetch_open_orders(None, None, None, {"ofs": offset}),
                ),
                page_size=PAGE_SIZE,
                max_pages=MAX_PAGES,
                label="fetch_open_orders",
            )

        orders: dict[str, OrderRecord] = {}
        now = datetime.now(UTC)
        for entry in entries:
            instrument = self._instrument_for_symbol(client, entry.get("symbol"))
            if instrument is None:
                logger.warning(
                    "Skipping CCXT open order for unmapped symbol %r", entry.get("symbol")
                )
                continue
            try:
                order = translate_open_order(
                    entry,
                    instrument=instrument,
                    fallback_time=now,
                    exchange_id=self._exchange_id,
                )
            except PlatformError:
                logger.exception("Skipping malformed CCXT open order entry: %s", entry)
                continue
            if order is None:
                logger.debug("Skipping CCXT protection order %r", entry.get("id"))
                continue
            symbol = entry.get("symbol")
            if isinstance(symbol, str) and symbol.strip():
                self._order_hints[order.client_order_id] = _OrderHint(
                    symbol=symbol, trigger=self._entry_is_trigger(entry)
                )
            orders[order.client_order_id] = order
        return orders

    async def fetch_fills(self, *, since: datetime | None = None) -> dict[str, list[FillRecord]]:
        """Fetch recent trades, grouped by the client order id they join to.

        Trades carry the venue order id but not always the client order id, so
        fills are joined through order snapshots from the same pass. OKX trigger
        fills are filed under a child order id, which joins back through the
        child's ``linkedAlgoOrd`` and the algo id listing. A trade whose order
        cannot be joined keeps a namespaced venue key; core still reconciles it
        by ``platform_fill_id``. The venue window is widened by a small margin
        because Kraken's ``start`` is exclusive.
        """
        client = self._require_client()
        if since is not None and since.tzinfo is None:
            raise ValueError("since must be timezone-aware (UTC)")
        since_ms = (
            None
            if since is None
            else max(0, int(since.timestamp() * 1000) - FILL_LOOKBACK_MARGIN_MS)
        )

        bitget_open_entries: list[Mapping[str, object]] = []
        bitget_symbols: list[str] = []
        if self._is_okx:
            response = await self._call(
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
        elif self._is_bitget:
            # Bitget fills are symbol scoped, so the open order listing and the
            # known order hints first establish which symbols can have trades.
            for product_type in self._bitget_product_types():
                bitget_open_entries.extend(
                    await self._bitget_open_entries(
                        client, trigger=False, product_type=product_type
                    )
                )
                bitget_open_entries.extend(
                    await self._bitget_open_entries(client, trigger=True, product_type=product_type)
                )
            bitget_symbols = await self._bitget_trade_symbols(bitget_open_entries)
            trades = []
            for symbol in bitget_symbols:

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

                page = await self._call("fetch_my_trades", fetch_trades)
                trades.extend(self._bitget_entry_list(page, "fetch_my_trades"))
        else:
            trades = await fetch_pages(
                lambda offset: self._call(
                    "fetch_my_trades",
                    lambda: client.fetch_my_trades(None, since_ms, None, {"ofs": offset}),
                ),
                page_size=PAGE_SIZE,
                max_pages=MAX_PAGES,
                label="fetch_my_trades",
            )
        if not trades:
            return {}

        id_map = {platform_id: client_id for client_id, platform_id in self._order_refs.items()}
        open_regular: list[Mapping[str, object]] = []
        open_trigger: list[Mapping[str, object]] = []
        if self._is_okx:
            open_regular = await self._okx_open_entries(client, trigger=False)
            open_trigger = await self._okx_open_entries(client, trigger=True)
            open_entries: list[Mapping[str, object]] = open_regular + open_trigger
        elif self._is_bitget:
            open_entries = bitget_open_entries
        else:
            open_entries = await fetch_pages(
                lambda offset: self._call(
                    "fetch_open_orders",
                    lambda: client.fetch_open_orders(None, None, None, {"ofs": offset}),
                ),
                page_size=PAGE_SIZE,
                max_pages=MAX_PAGES,
                label="fetch_open_orders",
            )
        id_map.update(order_id_client_map(open_entries, exchange_id=self._exchange_id))

        unresolved = any(
            trade_client_order_id(trade, exchange_id=self._exchange_id) is None
            and trade_order_id(trade) not in id_map
            for trade in trades
        )
        if unresolved and self._is_okx:
            history_since_ms = self._okx_history_since_ms(since)
            closed_regular = await self._okx_closed_entries(
                client, trigger=False, since_ms=history_since_ms
            )
            closed_trigger = await self._okx_closed_entries(
                client, trigger=True, since_ms=history_since_ms
            )
            canceled_regular = await self._okx_canceled_entries(
                client, trigger=False, since_ms=history_since_ms
            )
            canceled_trigger = await self._okx_canceled_entries(
                client, trigger=True, since_ms=history_since_ms
            )
            history_entries = closed_regular + canceled_regular
            algo_map = order_id_client_map(
                open_trigger + closed_trigger + canceled_trigger, exchange_id="okx"
            )
            id_map.update(order_id_client_map(history_entries, exchange_id="okx"))
            id_map.update(linked_algo_client_map(open_regular + history_entries, algo_map))
        elif unresolved and self._is_bitget:
            history_since_ms = self._bitget_history_since_ms(since)
            history_entries = []
            for symbol in bitget_symbols:
                for trigger in (False, True):
                    history_entries.extend(
                        await self._bitget_history_entries(
                            client,
                            trigger=trigger,
                            symbol=symbol,
                            since_ms=history_since_ms,
                        )
                    )
            id_map.update(order_id_client_map(history_entries, exchange_id=self._exchange_id))
        elif unresolved:
            closed_entries = await fetch_pages(
                lambda offset: self._call(
                    "fetch_closed_orders",
                    lambda: client.fetch_closed_orders(None, since_ms, None, {"ofs": offset}),
                ),
                page_size=PAGE_SIZE,
                max_pages=MAX_PAGES,
                label="fetch_closed_orders",
            )
            id_map.update(order_id_client_map(closed_entries, exchange_id=self._exchange_id))

        fills: dict[str, list[FillRecord]] = {}
        for trade in trades:
            instrument = self._instrument_for_symbol(client, trade.get("symbol"))
            if instrument is None:
                logger.warning("Skipping CCXT trade for unmapped symbol %r", trade.get("symbol"))
                continue
            try:
                client_order_id = fill_client_order_id(trade, id_map, exchange_id=self._exchange_id)
                fill = translate_trade(
                    trade, instrument=instrument, client_order_id=client_order_id
                )
            except PlatformError:
                logger.exception("Skipping malformed CCXT trade entry: %s", trade)
                continue
            fills.setdefault(client_order_id, []).append(fill)
        return fills

    # ------------------------------------------------------------------
    # Market data
    # ------------------------------------------------------------------

    def capability_matrix(self, instrument: Instrument) -> CcxtCapabilityMatrix:
        """Return the reviewed capability matrix for one instrument.

        A feature is enabled only when the resolved profile certifies it and
        this adapter exposes it for *instrument*. OKX linear swaps in net mode
        implement position protection as owned protective algo orders, and the
        shipped profile records that evidence. Native trailing is unsupported
        for every reviewed profile today.
        """
        return build_capability_matrix(
            self._profile,
            order_types=self.supported_order_types(),
            market_data=self.market_data_capability(instrument),
            position_protection=self.position_protection_capability(instrument),
            native_trailing=self.trailing_capability(instrument),
            private_streams=self.streams_connected,
            instrument=instrument,
        )

    def market_data_capability(self, instrument: Instrument) -> MarketDataCapability:
        """Declare ticker and candle reads for the connected CCXT profile.

        Tickers expose last, bid, and ask for every market type and mark only
        for derivatives. Candle timeframes are the intersection of the core set
        with what the venue advertises after markets load; a disconnected
        adapter advertises nothing.
        """
        client = self._client
        if client is None:
            return super().market_data_capability(instrument)
        try:
            self._order_symbol(client, instrument)
        except InvalidSymbolError:
            return super().market_data_capability(instrument)

        bases = {TrailingBasis.LAST, TrailingBasis.BID, TrailingBasis.ASK}
        if instrument.asset_class is AssetClass.FUTURES:
            bases.add(TrailingBasis.MARK)
        return MarketDataCapability(
            ticker_bases=frozenset(bases),
            min_ticker_interval_seconds=1.0,
            candle_timeframes=supported_timeframes(getattr(client, "timeframes", None)),
            streaming_ticker=False,
        )

    async def fetch_ticker(self, instrument: Instrument) -> Ticker | None:
        """Fetch a fresh CCXT ticker for one instrument."""
        client = self._require_client()
        symbol = self._order_symbol(client, instrument)
        response = await self._call("fetch_ticker", lambda: client.fetch_ticker(symbol))
        return parse_ticker(response, derivative=instrument.asset_class is AssetClass.FUTURES)

    async def fetch_candles(
        self,
        instrument: Instrument,
        timeframe: CandleTimeframe,
        *,
        limit: int,
    ) -> list[Candle]:
        """Fetch closed CCXT candles, oldest first and most recent last.

        One extra bar is requested so dropping the forming candle still leaves
        ``limit`` closed candles. When ``limit`` exceeds the per-request page,
        older pages are requested with ``since`` and merged by open time. A
        venue that ignores the offset stops paging instead of looping; fewer
        closed candles than ``limit`` is allowed.
        """
        if limit < 1:
            raise ValueError("limit must be at least 1")
        client = self._require_client()
        symbol = self._order_symbol(client, instrument)
        timeframes = getattr(client, "timeframes", None)
        if not isinstance(timeframes, Mapping):
            raise PlatformConnectionError("CCXT timeframes are not loaded; reconnect the adapter")
        if timeframe.value not in timeframes:
            raise UnsupportedOrderTypeError(
                f"CCXT {self._config.exchange_id!r} "
                f"{self._config.profile_key.market_type.value} does not support the "
                f"{timeframe.value} candle timeframe"
            )

        rows = await self._fetch_ohlcv_rows(client, symbol, timeframe=timeframe, limit=limit)
        return parse_ohlcv(rows, timeframe=timeframe, now=datetime.now(UTC))[-limit:]

    # ------------------------------------------------------------------
    # Core attachments
    # ------------------------------------------------------------------

    def attach_event_bus(self, event_bus: EventBus) -> None:
        """Use the single event bus owned by the core engine."""
        self._event_bus = event_bus

    # ------------------------------------------------------------------
    # Private streams
    # ------------------------------------------------------------------

    @property
    def streams_connected(self) -> bool:
        """Whether every stream channel is currently delivering."""
        return self._streams is not None and self._streams.running

    async def _start_streams(self, client: Any) -> None:
        """Start private streams only under a profile that certifies them.

        A profile without STREAMS evidence keeps the REST-only client. When it
        does certify streams, the channels are the watch methods the pinned
        class actually exposes; if the two core channels are unavailable no
        supervisor starts and the capability matrix keeps streams disabled.
        The supervisor never fails the REST connection.
        """
        if not self._profile.certifies(ProfileCapability.STREAMS):
            return
        channels = self._stream_channels(client)
        if not channels:
            logger.warning(
                "CCXT %s profile certifies streams but the client exposes no watch methods",
                self._config.exchange_id,
            )
            return
        supervisor = StreamSupervisor(
            channels,
            on_state=self._on_stream_state,
            on_recovered=self._repair_stream_gaps,
        )
        self._streams = supervisor
        await supervisor.start()

    async def _stop_streams(self) -> None:
        """Cancel every channel task before the vendor client is closed."""
        supervisor, self._streams = self._streams, None
        if supervisor is not None:
            await supervisor.stop()

    def _stream_channels(self, client: Any) -> tuple[StreamChannel, ...]:
        """Return the channels this client can supervise.

        Orders and fills are the minimum: without both there is no stream
        capability to claim. Balance and position watches are added when the
        class exposes them, and positions only for a market family with
        position legs.
        """
        if not callable(getattr(client, "watch_orders", None)) or not callable(
            getattr(client, "watch_my_trades", None)
        ):
            return ()
        channels = [
            StreamChannel("orders", lambda: client.watch_orders(), self._handle_order_payload),
            StreamChannel("fills", lambda: client.watch_my_trades(), self._handle_fill_payload),
        ]
        if callable(getattr(client, "watch_balance", None)):
            channels.append(
                StreamChannel(
                    "balance",
                    lambda: client.watch_balance(),
                    self._handle_balance_payload,
                )
            )
        if self._config.profile_key.market_type is not CcxtMarketType.SPOT and callable(
            getattr(client, "watch_positions", None)
        ):
            channels.append(
                StreamChannel(
                    "positions",
                    lambda: client.watch_positions(),
                    self._handle_position_payload,
                )
            )
        return tuple(channels)

    def _handle_order_payload(self, payload: Any) -> None:
        """Publish one order snapshot per accepted stream update."""
        client = self._client
        if client is None:
            return
        for entry in mapping_entries(payload):
            instrument = self._instrument_for_symbol(client, entry.get("symbol"))
            if instrument is None:
                logger.warning(
                    "Skipping CCXT stream order for unmapped symbol %r", entry.get("symbol")
                )
                continue
            try:
                order = order_from_stream(
                    entry,
                    instrument=instrument,
                    fallback_time=utc_now(),
                    exchange_id=self._exchange_id,
                )
            except PlatformError:
                logger.exception("Skipping malformed CCXT stream order: %s", entry)
                continue
            if order is None:
                logger.debug("Skipping CCXT protection order %r", entry.get("id"))
                continue
            platform_id = order.platform_order_id
            if platform_id is not None:
                self._stream_order_ids[platform_id] = order.client_order_id
                self._order_refs[order.client_order_id] = platform_id
            if not self._stream_dedup.accept_order(order):
                continue
            self._publish_order_status(order)

    def _handle_fill_payload(self, payload: Any) -> None:
        """Publish one fill per accepted trade, deduped by venue execution id."""
        client = self._client
        if client is None:
            return
        id_map = dict(self._stream_order_ids)
        id_map.update({platform_id: cid for cid, platform_id in self._order_refs.items()})
        for entry in mapping_entries(payload):
            instrument = self._instrument_for_symbol(client, entry.get("symbol"))
            if instrument is None:
                logger.warning(
                    "Skipping CCXT stream trade for unmapped symbol %r", entry.get("symbol")
                )
                continue
            try:
                client_order_id = fill_client_order_id(entry, id_map, exchange_id=self._exchange_id)
                fill = fill_from_stream(
                    entry, instrument=instrument, client_order_id=client_order_id
                )
            except PlatformError:
                logger.exception("Skipping malformed CCXT stream trade: %s", entry)
                continue
            if not self._stream_dedup.accept_fill(fill):
                continue
            self._publish_fill(fill)

    def _handle_position_payload(self, payload: Any) -> None:
        """Publish one position leg per accepted update; a zero leg is a close."""
        client = self._client
        if client is None:
            return
        for entry in mapping_entries(payload):
            instrument = self._instrument_for_symbol(client, entry.get("symbol"))
            if instrument is None:
                logger.warning(
                    "Skipping CCXT stream position for unmapped symbol %r", entry.get("symbol")
                )
                continue
            try:
                position = position_from_stream(
                    entry,
                    instrument=instrument,
                    fallback_time=utc_now(),
                    exchange_id=self._exchange_id,
                )
            except PlatformError:
                logger.exception("Skipping malformed CCXT stream position: %s", entry)
                continue
            if not self._stream_dedup.accept_position(position):
                continue
            self._publish_position(position)

    @staticmethod
    def _bitget_balance_entry(entry: Mapping[str, object]) -> Mapping[str, object]:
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
            except (InvalidOperation, ValueError):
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

    def _handle_balance_payload(self, payload: Any) -> None:
        """Publish the balances a partial snapshot names, never the absent ones."""
        now = utc_now()
        for entry in mapping_entries(payload):
            if self._is_bitget:
                entry = self._bitget_balance_entry(entry)
            try:
                balances = balances_from_stream(entry, updated_at=now)
            except PlatformError:
                logger.exception("Skipping malformed CCXT stream balance: %s", entry)
                continue
            for balance in balances:
                if not self._stream_dedup.accept_balance(balance):
                    continue
                self._publish_balance(balance)

    def _on_stream_state(self, connected: bool) -> None:
        """Announce stream loss and recovery so core reconciles the gap.

        A False to True transition is what asks core to reconcile; the first
        connect already published True, so only a real stream failure can make
        the pair.
        """
        if not connected:
            self._stream_lost_at = utc_now()
        self._publish_connection_state(connected)

    async def _repair_stream_gaps(self) -> None:
        """Best effort REST repair of the window a stream outage missed.

        Open orders re-seed the venue id map and republish any state the stream
        missed; fills are read only from the outage onward and deduped by venue
        execution id, so a fill both paths saw is published once. Core runs its
        own reconciliation on the recovery event; this run is what makes the
        adapter-level view current first. Neither failure is fatal: the replay
        is repeated by core, and the next reconnect tries again.
        """
        client = self._client
        if client is None or not self._connected:
            return
        try:
            open_orders = await self.fetch_open_orders()
        except Exception:
            logger.exception("CCXT stream recovery could not fetch open orders")
        else:
            for order in open_orders.values():
                platform_id = order.platform_order_id
                if platform_id is not None:
                    self._stream_order_ids[platform_id] = order.client_order_id
                    self._order_refs[order.client_order_id] = platform_id
                if self._stream_dedup.accept_order(order):
                    self._publish_order_status(order)
        try:
            fills = await self.fetch_fills(since=self._stream_lost_at)
        except Exception:
            logger.exception("CCXT stream recovery could not fetch fills")
            return
        for records in fills.values():
            for fill in records:
                if self._stream_dedup.accept_fill(fill):
                    self._publish_fill(fill)

    def _publish_order_status(self, order: OrderRecord) -> None:
        self._event_bus.publish(
            OrderStatusEvent(
                event_id=str(uuid7()),
                timestamp=utc_now(),
                adapter_name=self.platform_name,
                account_id=self.account_id,
                correlation_id=None,
                order=order,
            )
        )

    def _publish_fill(self, fill: FillRecord) -> None:
        self._event_bus.publish(
            FillEvent(
                event_id=str(uuid7()),
                timestamp=utc_now(),
                adapter_name=self.platform_name,
                account_id=self.account_id,
                correlation_id=None,
                fill=fill,
            )
        )

    def _publish_position(self, position: Position) -> None:
        self._event_bus.publish(
            PositionUpdateEvent(
                event_id=str(uuid7()),
                timestamp=utc_now(),
                adapter_name=self.platform_name,
                account_id=self.account_id,
                correlation_id=None,
                position=position,
            )
        )

    def _publish_balance(self, balance: Balance) -> None:
        self._event_bus.publish(
            BalanceUpdateEvent(
                event_id=str(uuid7()),
                timestamp=utc_now(),
                adapter_name=self.platform_name,
                account_id=self.account_id,
                correlation_id=None,
                balance=balance,
            )
        )

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    @property
    def _exchange_id(self) -> str:
        return self._config.profile_key.exchange_id

    @property
    def _is_okx(self) -> bool:
        return self._exchange_id == "okx"

    @property
    def _is_bitget(self) -> bool:
        return self._exchange_id == "bitget"

    def _okx_inst_type(self) -> str:
        return self._config.profile_key.market_type.value.upper()

    def _exchange_factory(self) -> Any:
        module_name = (
            "ccxt.pro"
            if self._profile.certifies(ProfileCapability.STREAMS)
            else "ccxt.async_support"
        )
        module = _load_ccxt_module(module_name)
        factory = getattr(module, self._config.exchange_id, None)
        if not callable(factory):
            raise PlatformConnectionError(
                f"CCXT does not provide exchange {self._config.exchange_id!r}"
            )
        return factory

    def _client_parameters(self) -> dict[str, Any]:
        options: dict[str, Any] = {"defaultType": self._config.market_type.value}
        if self._config.subtype is not None:
            options["defaultSubType"] = self._config.subtype
        options.update(self._config.options)

        parameters: dict[str, Any] = {
            "enableRateLimit": self._config.enable_rate_limit,
            "timeout": self._config.timeout_ms,
            "options": options,
        }
        if self._config.has_credentials:
            parameters["apiKey"] = self._config.api_key
            parameters["secret"] = self._config.api_secret
            if self._config.password:
                parameters["password"] = self._config.password
        return parameters

    def _apply_environment(self, client: Any) -> None:
        """Select a non live environment before any authenticated request.

        OKX advertises the demo environment through a simulated trading header
        rather than a demo URL key, so ``set_sandbox_mode`` is the switch and
        the generic URL check does not apply.
        """
        environment = self._config.environment
        if environment is CcxtEnvironment.LIVE:
            return

        if self._is_okx:
            if environment is not CcxtEnvironment.DEMO:
                raise PlatformConnectionError(
                    f"OKX provides only a demo environment, not {environment.value}"
                )
            client.set_sandbox_mode(True)
            return

        if self._is_bitget:
            # Bitget demo trading is a paper trading header on the regular
            # endpoints, not a separate URL; ccxt maps it to sandboxMode.
            if environment is not CcxtEnvironment.DEMO:
                raise PlatformConnectionError(
                    f"Bitget provides only a demo environment, not {environment.value}"
                )
            client.enable_demo_trading(True)
            return

        urls = getattr(client, "urls", None)
        key = "test" if environment is CcxtEnvironment.SANDBOX else "demo"
        if not isinstance(urls, dict) or not urls.get(key):
            raise PlatformConnectionError(
                f"{self._config.exchange_id!r} does not provide a {environment.value} environment"
            )

        if environment is CcxtEnvironment.SANDBOX:
            client.set_sandbox_mode(True)
        else:
            client.enable_demo_trading(True)

    def _require_client(self) -> Any:
        client = self._client
        if client is None or not self._connected:
            raise PlatformConnectionError(
                f"{self.platform_name} adapter is not connected; call connect first"
            )
        return client

    async def _call(
        self,
        operation: str,
        factory: Callable[[], Awaitable[Any]],
    ) -> Any:
        """Run one vendor call, pacing it and translating every failure."""
        self._rate_limit_tracker.note_request()
        try:
            return await factory()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            mapped = map_ccxt_error(exc, operation=operation)
            if isinstance(mapped, RateLimitError):
                self._rate_limit_tracker.note_rate_limit()
            raise mapped from exc

    async def _fetch_ohlcv_rows(
        self,
        client: Any,
        symbol: str,
        *,
        timeframe: CandleTimeframe,
        limit: int,
    ) -> list[object]:
        """Collect enough raw OHLCV rows for *limit* closed candles.

        Pages older history with ``since`` when one request cannot satisfy the
        limit. Paging stops on a short page, a page that adds no new open time
        (the venue ignored the window), or the page budget; all three leave a
        valid, possibly shorter history rather than inventing bars.
        """
        span_ms = candle_seconds(timeframe) * 1000
        needed = limit + 1
        page_limit = min(needed, OHLCV_PAGE_SIZE)
        rows: dict[object, object] = {}
        since: int | None = None
        for _ in range(MAX_OHLCV_PAGES):

            def fetch_page(since_ms: int | None = since) -> Any:
                return client.fetch_ohlcv(symbol, timeframe.value, since_ms, page_limit)

            page = await self._call("fetch_ohlcv", fetch_page)
            if not isinstance(page, (list, tuple)):
                raise PlatformError(f"CCXT OHLCV response is not a list: {page!r}")
            added = 0
            for row in page:
                key = ohlcv_key(row)
                if key not in rows:
                    rows[key] = row
                    added += 1
            if len(page) < page_limit or added == 0 or len(rows) >= needed:
                break
            earliest = earliest_ohlcv_ms(page)
            if earliest is None:
                break
            since = max(earliest - span_ms * page_limit, 1)
        return list(rows.values())

    def _instrument_for_symbol(self, client: Any, symbol: object) -> Instrument | None:
        """Resolve a CCXT unified symbol to an instrument for this profile.

        Returns ``None`` for a symbol that is absent, belongs to another market
        type, or cannot be represented, so a stray entry is skipped rather than
        aborting the whole snapshot.
        """
        if not isinstance(symbol, str) or not symbol.strip():
            return None
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            raise PlatformConnectionError("CCXT markets are not loaded; reconnect the adapter")
        market = markets.get(symbol)
        if not isinstance(market, Mapping):
            return None
        profile = self._config.profile_key
        if market.get("type") != profile.market_type.value:
            return None
        if profile.subtype == "linear" and market.get("linear") is not True:
            return None
        if profile.subtype == "inverse" and market.get("inverse") is not True:
            return None
        try:
            return instrument_from_market(market)
        except (InvalidSymbolError, PlatformError, UnsupportedProfileError):
            logger.warning("Skipping CCXT market that cannot be represented: %r", symbol)
            return None

    def _order_symbol(self, client: Any, instrument: Instrument) -> str:
        markets = getattr(client, "markets", None)
        if not isinstance(markets, Mapping):
            raise PlatformConnectionError("CCXT markets are not loaded; reconnect the adapter")
        profile = self._config.profile_key
        market = resolve_market(
            instrument,
            markets,
            market_type=profile.market_type,
            subtype=profile.subtype,
        )
        symbol = market.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("CCXT market has no unified symbol")
        return symbol

    def _format_amount(self, client: Any, symbol: str, value: object) -> str:
        return self._precision_value(client, "amount_to_precision", symbol, value, "quantity")

    def _format_price(self, client: Any, symbol: str, value: object) -> str:
        return self._precision_value(client, "price_to_precision", symbol, value, "price")

    def _precision_value(
        self,
        client: Any,
        method_name: str,
        symbol: str,
        value: object,
        field: str,
    ) -> str:
        try:
            parsed = as_decimal(value, field=field)
        except ValueError as exc:
            raise InvalidOrderError(str(exc)) from exc
        method = getattr(client, method_name, None)
        if not callable(method):
            raise PlatformConnectionError(
                f"CCXT client does not expose {method_name}; cannot format {field}"
            )
        try:
            text = method(symbol, format(parsed, "f"))
        except Exception as exc:
            raise map_ccxt_error(exc, operation=f"format_{field}") from exc
        if not isinstance(text, str):
            raise PlatformError(f"CCXT {method_name} returned a non string {field}")
        try:
            formatted = as_decimal(text, field=field)
        except ValueError as exc:
            raise PlatformError(f"CCXT {method_name} returned an invalid {field}") from exc
        if formatted <= 0:
            raise InvalidOrderError(f"{field} rounds to zero at the market precision of {symbol}")
        return text

    async def _find_entry(
        self,
        client: Any,
        client_order_id: str,
        venue_client_order_id: str,
    ) -> Mapping[str, object] | None:
        platform_id = self._order_refs.get(client_order_id)
        if platform_id is not None:
            entry = await self._fetch_entry_by_id(client, platform_id)
            if entry is not None:
                return entry
        entry = await self._fetch_open_entry(client, venue_client_order_id)
        if entry is not None:
            return entry
        return await self._fetch_closed_entry(client, venue_client_order_id)

    async def _fetch_entry_by_id(
        self,
        client: Any,
        platform_id: str,
    ) -> Mapping[str, object] | None:
        try:
            response = await self._call("fetch_order", lambda: client.fetch_order(platform_id))
        except OrderNotFoundError:
            return None
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT fetch_order did not return an order mapping")
        return response

    async def _fetch_open_entry(
        self,
        client: Any,
        venue_client_order_id: str,
    ) -> Mapping[str, object] | None:
        entries = await self._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(
                None,
                None,
                None,
                {"clientOrderId": venue_client_order_id},
            ),
        )
        return self._matching_entry(entries, venue_client_order_id, "fetch_open_orders")

    async def _fetch_closed_entry(
        self,
        client: Any,
        venue_client_order_id: str,
        *,
        since: datetime | None = None,
    ) -> Mapping[str, object] | None:
        since_ms = None
        if since is not None:
            since_ms = max(0, int(since.timestamp() * 1000) - _CLOSED_LOOKUP_MARGIN_MS)
        entries = await self._call(
            "fetch_closed_orders",
            lambda: client.fetch_closed_orders(
                None,
                since_ms,
                None,
                {"clientOrderId": venue_client_order_id},
            ),
        )
        return self._matching_entry(entries, venue_client_order_id, "fetch_closed_orders")

    def _matching_entry(
        self,
        entries: object,
        venue_client_order_id: str,
        operation: str,
    ) -> Mapping[str, object] | None:
        if not isinstance(entries, (list, tuple)):
            raise PlatformError(f"CCXT {operation} did not return an order list")
        matches = [
            entry
            for entry in entries
            if isinstance(entry, Mapping)
            and is_same_client_order_id(entry_client_order_id(entry), venue_client_order_id)
        ]
        if not matches:
            return None
        if len(matches) > 1:
            raise PlatformError(
                f"CCXT {operation} returned multiple orders for one client order id"
            )
        return matches[0]

    async def _recover_okx_order(
        self,
        client: Any,
        context: OrderRecoveryContext,
    ) -> OrderResolution:
        """Resolve an outstanding OKX submission through its own lookups.

        A known symbol and trigger flag come from the submission hint or from
        the intent. The order is tried by client order ID first, then through
        open, closed, and canceled listings. Absence is only reported after
        those lookups complete inside the venue's seven day history window.
        """
        venue_id = to_okx_client_order_id(context.client_order_id)
        hint = self._order_hints.get(context.client_order_id)
        if hint is None:
            hint = _OrderHint(
                symbol=self._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        entry = await self._okx_find_entry(
            client,
            context.client_order_id,
            venue_id,
            hint=hint,
            since=context.submitted_at,
        )
        if entry is not None:
            return self._resolution_for(entry, context.client_order_id, exchange_id="okx")
        if datetime.now(UTC) - context.submitted_at > _OKX_HISTORY_WINDOW:
            return OrderResolution(
                kind=OrderResolutionKind.INDETERMINATE,
                detail="Submission predates the OKX seven day order history window",
            )
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="OKX open, closed, and canceled lookups returned no matching order",
        )

    async def _snapshot_okx_order(
        self,
        client: Any,
        context: OrderRecoveryContext,
    ) -> PlatformOrderSnapshot | None:
        """Return an OKX snapshot only when the echoed client order id matches."""
        venue_id = to_okx_client_order_id(context.client_order_id)
        hint = self._order_hints.get(context.client_order_id)
        if hint is None:
            hint = _OrderHint(
                symbol=self._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        entry = await self._okx_find_entry(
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

    async def _cancel_okx_order(self, client: Any, client_order_id: str) -> OrderResult:
        venue_id = to_okx_client_order_id(client_order_id)
        entry = await self._okx_find_entry(
            client,
            client_order_id,
            venue_id,
            hint=self._order_hints.get(client_order_id),
        )
        if entry is None:
            raise OrderNotFoundError(client_order_id)
        symbol = entry.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("OKX order lookup returned no symbol")
        trigger = self._entry_is_trigger(entry)
        params: dict[str, object] = {"clientOrderId": venue_id}
        if trigger:
            params["trigger"] = True
        await self._call("cancel_order", lambda: client.cancel_order(venue_id, symbol, params))
        result = await self.get_order_by_client_id(client_order_id)
        if result is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        self._order_refs.pop(client_order_id, None)
        self._order_hints.pop(client_order_id, None)
        return result

    async def _okx_find_entry(
        self,
        client: Any,
        client_order_id: str,
        venue_id: str,
        *,
        hint: _OrderHint | None,
        since: datetime | None = None,
    ) -> Mapping[str, object] | None:
        """Find one OKX order by client id, or prove every lookup found none.

        Any lookup failure raises, so a caller can distinguish an incomplete
        search from a completed one that found nothing.
        """
        if hint is not None:
            for trigger in (hint.trigger, not hint.trigger):
                entry = await self._fetch_okx_order_by_client_id(
                    client, venue_id, hint.symbol, trigger=trigger
                )
                if entry is not None:
                    self._order_hints[client_order_id] = _OrderHint(
                        symbol=hint.symbol, trigger=trigger
                    )
                    return entry
        for trigger in (False, True):
            entries = await self._okx_open_entries(client, trigger=trigger)
            match = self._match_okx_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        since_ms = self._okx_history_since_ms(since)
        for trigger in (False, True):
            entries = await self._okx_closed_entries(client, trigger=trigger, since_ms=since_ms)
            match = self._match_okx_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        for trigger in (False, True):
            entries = await self._okx_canceled_entries(client, trigger=trigger, since_ms=since_ms)
            match = self._match_okx_entry(entries, client_order_id, venue_id)
            if match is not None:
                return match
        return None

    async def _fetch_okx_order_by_client_id(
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
            response = await self._call(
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

    def _match_okx_entry(
        self,
        entries: list[Mapping[str, object]],
        client_order_id: str,
        venue_id: str,
    ) -> Mapping[str, object] | None:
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
            self._order_hints[client_order_id] = _OrderHint(
                symbol=symbol, trigger=self._entry_is_trigger(match)
            )
        return match

    async def _okx_open_entries(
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
            params: dict[str, object] = {"instType": self._okx_inst_type()}
            if trigger:
                params["trigger"] = True
            if after is not None:
                params["after"] = after

            async def fetch_page(
                page_params: dict[str, object] = params,
            ) -> Any:
                return await client.fetch_open_orders(None, None, PAGE_SIZE, page_params)

            page = await self._call("fetch_open_orders", fetch_page)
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

    def _is_okx_protection_profile(self, instrument: Instrument) -> bool:
        """Whether the configured profile can carry owned protective orders."""
        profile = self._config.profile_key
        return (
            self._exchange_id == "okx"
            and profile.market_type is CcxtMarketType.SWAP
            and profile.subtype == "linear"
            and self._config.account_mode == "net"
            and instrument.asset_class is AssetClass.FUTURES
        )

    def _supports_okx_protection(self, instrument: Instrument) -> bool:
        return (
            self._is_okx_protection_profile(instrument)
            and self._client is not None
            and self._connected
        )

    async def _okx_position_entry(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> Mapping[str, object] | None:
        """Return the raw OKX position entry for *position_id*, or ``None``."""
        response = await self._call(
            "fetch_positions",
            lambda: client.fetch_positions(None, {"instType": self._okx_inst_type()}),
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

    async def _okx_paged_algo_entries(
        self,
        client: Any,
        *,
        symbol: str,
        ord_type: str,
    ) -> list[Mapping[str, object]]:
        """Read every pending OKX algo order of one type for *symbol*.

        Uses the same ``after`` cursor and no progress rule as the open order
        listing, so a partial page is never returned as a complete set.
        """
        label = f"OKX {ord_type} algo orders"
        entries: list[Mapping[str, object]] = []
        seen: set[object] = set()
        after: str | None = None
        for _ in range(MAX_PAGES):
            params: dict[str, object] = {
                "instType": self._okx_inst_type(),
                "trigger": True,
                "ordType": ord_type,
            }
            if after is not None:
                params["after"] = after

            async def fetch_page(
                page_params: dict[str, object] = params,
            ) -> Any:
                return await client.fetch_open_orders(symbol, None, PAGE_SIZE, page_params)

            page = await self._call("fetch_open_orders", fetch_page)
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

    async def _okx_protection_entries(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> list[Mapping[str, object]]:
        """Return the adapter's pending protective orders for one position."""
        entries: list[Mapping[str, object]] = []
        for ord_type in ("conditional", "oco"):
            entries.extend(
                await self._okx_paged_algo_entries(client, symbol=symbol, ord_type=ord_type)
            )
        return [
            entry for entry in entries if is_okx_protection_entry(entry, position_id=position_id)
        ]

    def _read_protection(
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

    async def _okx_cancel_entries(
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
                await self._call("cancel_order", cancel_one)
            except OrderNotFoundError:
                continue

    async def _await_okx_protection_cancelled(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> None:
        """Confirm no owned protective order remains before a replacement."""
        for attempt in range(_PROTECTION_CANCEL_ATTEMPTS):
            remaining = await self._okx_protection_entries(
                client, symbol=symbol, position_id=position_id
            )
            if not remaining:
                return
            if attempt + 1 < _PROTECTION_CANCEL_ATTEMPTS:
                await asyncio.sleep(_PROTECTION_CANCEL_INTERVAL_SECONDS)
        raise PlatformError("OKX protective orders did not cancel; refusing to place a replacement")

    async def _okx_clear_owned(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> None:
        owned = await self._okx_protection_entries(client, symbol=symbol, position_id=position_id)
        if not owned:
            return
        await self._okx_cancel_entries(client, owned)
        await self._await_okx_protection_cancelled(client, symbol=symbol, position_id=position_id)

    async def _okx_place_protection(
        self,
        client: Any,
        request: OkxProtectionOrder,
    ) -> None:
        """Submit one protective algo order and reject a venue refusal."""
        response = await self._call(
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

    def _merged_protection_price(
        self,
        client: Any,
        symbol: str,
        requested: TpSlAttachment | None,
        current: TpSlAttachment | None,
    ) -> str | None:
        """Format a requested side, or keep the current side's price."""
        if requested is not None:
            return self._format_price(client, symbol, requested.trigger_price)
        return self._protection_price(client, symbol, current)

    def _protection_price(
        self,
        client: Any,
        symbol: str,
        attachment: TpSlAttachment | None,
    ) -> str | None:
        if attachment is None:
            return None
        return self._format_price(client, symbol, attachment.trigger_price)

    @staticmethod
    def _market_reference(ticker: Ticker, basis: TrailingBasis | None) -> Decimal | None:
        """Return the market price a trigger of *basis* is validated against."""
        if basis is TrailingBasis.MARK and ticker.mark is not None:
            return ticker.mark
        if ticker.last is not None:
            return ticker.last
        return ticker.mark

    async def _validate_protection_prices(
        self,
        instrument: Instrument,
        quantity: Decimal,
        *,
        take_profit: TpSlAttachment | None,
        stop_loss: TpSlAttachment | None,
        take_profit_basis: TrailingBasis | None,
        stop_loss_basis: TrailingBasis | None,
    ) -> None:
        """Reject a trigger OKX would refuse before cancelling the current ones.

        OKX cancels a protective order before it places the replacement, so an
        invalid price would leave the position unprotected. The venue rejects a
        stop on the wrong side of the market and a take profit on the same side,
        so both merged prices are checked against a fresh quote first. A side
        that survives here is then cancelled and replaced as before.
        """
        if take_profit is None and stop_loss is None:
            return
        ticker = await self.fetch_ticker(instrument)
        if ticker is None:
            return
        long = quantity > 0
        if stop_loss is not None:
            reference = self._market_reference(ticker, stop_loss_basis)
            if reference is not None:
                price = stop_loss.trigger_price
                if long and not price < reference:
                    raise InvalidOrderError(
                        f"stop loss {price} must be below the market price {reference} "
                        "for a long OKX position"
                    )
                if not long and not price > reference:
                    raise InvalidOrderError(
                        f"stop loss {price} must be above the market price {reference} "
                        "for a short OKX position"
                    )
        if take_profit is not None:
            reference = self._market_reference(ticker, take_profit_basis)
            if reference is not None:
                price = take_profit.trigger_price
                if long and not price > reference:
                    raise InvalidOrderError(
                        f"take profit {price} must be above the market price {reference} "
                        "for a long OKX position"
                    )
                if not long and not price < reference:
                    raise InvalidOrderError(
                        f"take profit {price} must be below the market price {reference} "
                        "for a short OKX position"
                    )

    async def _okx_closed_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        since_ms: int,
    ) -> list[Mapping[str, object]]:
        params: dict[str, object] = {
            "instType": self._okx_inst_type(),
            "paginate": True,
            "maxEntriesPerRequest": _OKX_MAX_ENTRIES_PER_REQUEST,
        }
        if trigger:
            params["trigger"] = True
        response = await self._call(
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

    async def _okx_canceled_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        since_ms: int,
    ) -> list[Mapping[str, object]]:
        params: dict[str, object] = {"instType": self._okx_inst_type()}
        if trigger:
            params["trigger"] = True
            params["ordType"] = "trigger"
        response = await self._call(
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

    def _okx_history_since_ms(self, reference: datetime | None) -> int:
        now = datetime.now(UTC)
        floor = now - _OKX_HISTORY_WINDOW
        if reference is not None:
            floor = max(floor, reference - timedelta(milliseconds=_CLOSED_LOOKUP_MARGIN_MS))
        return max(0, int(floor.timestamp() * 1000))

    # ------------------------------------------------------------------
    # Bitget linear swaps (demo environment)
    # ------------------------------------------------------------------

    def _bitget_product_types(self) -> tuple[str, ...]:
        """Return the Bitget product types a linear profile must cover."""
        if self._config.profile_key.subtype == "linear":
            return ("USDT-FUTURES", "USDC-FUTURES")
        return ("COIN-FUTURES",)

    def _bitget_history_since_ms(self, reference: datetime | None) -> int:
        now = datetime.now(UTC)
        floor = now - _BITGET_HISTORY_WINDOW
        if reference is not None:
            floor = max(floor, reference - timedelta(milliseconds=_CLOSED_LOOKUP_MARGIN_MS))
        return max(0, int(floor.timestamp() * 1000))

    async def _bitget_trade_symbols(
        self,
        open_entries: list[Mapping[str, object]],
    ) -> list[str]:
        """Return the unified symbols that can carry Bitget fills.

        Fills are queried per symbol, so the candidate set is the union of
        symbols seen at submission, symbols with open orders, and symbols with
        an open position leg.
        """
        symbols = {hint.symbol for hint in self._order_hints.values()}
        for entry in open_entries:
            symbol = entry.get("symbol")
            if isinstance(symbol, str) and symbol.strip():
                symbols.add(symbol)
        positions = await self.fetch_positions()
        for position in positions:
            platform_symbol = position.instrument.platform_symbol
            if platform_symbol:
                symbols.add(platform_symbol)
        return sorted(symbols)

    async def _bitget_open_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        plan_type: str | None = None,
        product_type: str | None = None,
        symbol: str | None = None,
        client_order_id: str | None = None,
    ) -> list[Mapping[str, object]]:
        """Read Bitget pending orders, regular or plan, for one product type.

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
        if client_order_id is not None and self._bitget_client_filter_supported():
            params["clientOrderId"] = client_order_id
        response = await self._call(
            "fetch_open_orders",
            lambda: client.fetch_open_orders(symbol, None, None, params),
        )
        return self._bitget_entry_list(response, "fetch_open_orders")

    async def _bitget_history_entries(
        self,
        client: Any,
        *,
        trigger: bool,
        product_type: str | None = None,
        symbol: str | None = None,
        since_ms: int | None = None,
        client_order_id: str | None = None,
    ) -> list[Mapping[str, object]]:
        """Read Bitget filled and canceled orders, regular or plan.

        ``fetch_closed_orders`` keeps only filled orders, so the combined
        canceled-and-closed listing is used directly; both statuses stay in
        the entries for the caller to interpret. ``clientOrderId`` is filtered
        server side only for a confirmed classic account, because the UTA
        listing ignores it.
        """
        params: dict[str, object] = {
            "paginate": True,
            "maxEntriesPerRequest": _BITGET_MAX_ENTRIES_PER_REQUEST,
        }
        if product_type is not None:
            params["productType"] = product_type
        if trigger:
            params["trigger"] = True
        if client_order_id is not None and self._bitget_client_filter_supported():
            params["clientOrderId"] = client_order_id
        response = await self._call(
            "fetch_canceled_and_closed_orders",
            lambda: client.fetch_canceled_and_closed_orders(symbol, since_ms, None, params),
        )
        return self._bitget_entry_list(response, "fetch_canceled_and_closed_orders")

    @staticmethod
    def _bitget_entry_list(response: object, operation: str) -> list[Mapping[str, object]]:
        if not isinstance(response, (list, tuple)):
            raise PlatformError(f"CCXT {operation} did not return a list")
        entries: list[Mapping[str, object]] = []
        for entry in response:
            if not isinstance(entry, Mapping):
                raise PlatformError(f"CCXT {operation} returned a non mapping entry")
            entries.append(entry)
        return entries

    def _match_bitget_entry(
        self,
        entries: list[Mapping[str, object]],
        client_order_id: str,
        venue_id: str,
    ) -> Mapping[str, object] | None:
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
            self._order_hints[client_order_id] = _OrderHint(
                symbol=symbol, trigger=self._entry_is_trigger(match)
            )
        return match

    async def _bitget_find_entry(
        self,
        client: Any,
        client_order_id: str,
        venue_id: str,
        *,
        hint: _OrderHint | None,
        since: datetime | None = None,
    ) -> Mapping[str, object] | None:
        """Find one Bitget order by client id across regular and plan orders.

        Every listing is filtered by ``clientOid`` server side, so each call
        returns at most the matching order. A known symbol also allows the
        direct order detail lookup for regular orders first.
        """
        symbol = hint.symbol if hint is not None else None
        since_ms = None
        if since is not None:
            since_ms = max(0, int(since.timestamp() * 1000) - _CLOSED_LOOKUP_MARGIN_MS)
        # A symbol scoped call derives the product type from the market, so the
        # explicit product type list only applies to account wide lookups.
        product_types: tuple[str | None, ...] = (
            (None,) if symbol is not None else self._bitget_product_types()
        )

        if symbol is not None:
            try:
                response = await self._call(
                    "fetch_order",
                    lambda: client.fetch_order(venue_id, symbol, {"clientOrderId": venue_id}),
                )
            except OrderNotFoundError:
                response = None
            if isinstance(response, Mapping) and response.get("id"):
                self._order_hints[client_order_id] = _OrderHint(symbol=symbol, trigger=False)
                return response

        for product_type in product_types:
            for trigger in (False, True):
                entries = await self._bitget_open_entries(
                    client,
                    trigger=trigger,
                    product_type=product_type,
                    symbol=symbol,
                    client_order_id=venue_id,
                )
                match = self._match_bitget_entry(entries, client_order_id, venue_id)
                if match is not None:
                    return match
        for product_type in product_types:
            for trigger in (False, True):
                entries = await self._bitget_history_entries(
                    client,
                    trigger=trigger,
                    product_type=product_type,
                    symbol=symbol,
                    since_ms=since_ms,
                    client_order_id=venue_id,
                )
                match = self._match_bitget_entry(entries, client_order_id, venue_id)
                if match is not None:
                    return match
        return None

    async def _cancel_bitget_order(self, client: Any, client_order_id: str) -> OrderResult:
        venue_id = to_bitget_client_order_id(client_order_id)
        entry = await self._bitget_find_entry(
            client,
            client_order_id,
            venue_id,
            hint=self._order_hints.get(client_order_id),
        )
        if entry is None:
            raise OrderNotFoundError(client_order_id)
        symbol = entry.get("symbol")
        if not isinstance(symbol, str) or not symbol.strip():
            raise PlatformError("Bitget order lookup returned no symbol")
        params: dict[str, object] = {"clientOrderId": venue_id}
        if self._entry_is_trigger(entry):
            params["trigger"] = True
        await self._call("cancel_order", lambda: client.cancel_order(venue_id, symbol, params))
        result = await self.get_order_by_client_id(client_order_id)
        if result is None:
            raise OrderNotFoundError(
                f"Order {client_order_id} was cancelled but could not be re-queried"
            )
        self._order_refs.pop(client_order_id, None)
        self._order_hints.pop(client_order_id, None)
        return result

    async def _recover_bitget_order(
        self,
        client: Any,
        context: OrderRecoveryContext,
    ) -> OrderResolution:
        """Resolve an outstanding Bitget submission through its own lookups.

        The symbol comes from the submission hint or the intent's instrument,
        and every listing is filtered by ``clientOid``. Absence is reported
        only after the open, history, and plan listings all complete empty.
        """
        venue_id = to_bitget_client_order_id(context.client_order_id)
        hint = self._order_hints.get(context.client_order_id)
        if hint is None:
            hint = _OrderHint(
                symbol=self._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        entry = await self._bitget_find_entry(
            client,
            context.client_order_id,
            venue_id,
            hint=hint,
            since=context.submitted_at,
        )
        if entry is not None:
            return self._resolution_for(entry, context.client_order_id, exchange_id="bitget")
        return OrderResolution(
            kind=OrderResolutionKind.ABSENT,
            detail="Bitget open and history lookups returned no matching order",
        )

    async def _snapshot_bitget_order(
        self,
        client: Any,
        context: OrderRecoveryContext,
    ) -> PlatformOrderSnapshot | None:
        """Return a Bitget snapshot only when the echoed client order id matches."""
        venue_id = to_bitget_client_order_id(context.client_order_id)
        hint = self._order_hints.get(context.client_order_id)
        if hint is None:
            hint = _OrderHint(
                symbol=self._order_symbol(client, context.instrument),
                trigger=context.intent.order_type in (OrderType.STOP, OrderType.STOP_LIMIT),
            )
        entry = await self._bitget_find_entry(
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
    # Bitget position protection (linear swaps, net mode)
    # ------------------------------------------------------------------

    def _is_bitget_protection_profile(self, instrument: Instrument) -> bool:
        """Whether the configured profile can carry owned TPSL plan orders."""
        profile = self._config.profile_key
        return (
            self._is_bitget
            and profile.market_type is CcxtMarketType.SWAP
            and profile.subtype == "linear"
            and self._config.account_mode == "net"
            and instrument.asset_class is AssetClass.FUTURES
        )

    def _supports_bitget_protection(self, instrument: Instrument) -> bool:
        return (
            self._is_bitget_protection_profile(instrument)
            and self._client is not None
            and self._connected
        )

    async def _bitget_position_entry(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> Mapping[str, object] | None:
        """Return the raw Bitget position entry for *position_id*, or ``None``."""
        matches: list[Mapping[str, object]] = []
        for product_type in self._bitget_product_types():

            def fetch_page(pt: str = product_type) -> Any:
                return client.fetch_positions(None, {"productType": pt})

            page = await self._call("fetch_positions", fetch_page)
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

    async def _bitget_protection_entries(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> list[Mapping[str, object]]:
        """Return the adapter's pending TPSL plan orders for one position."""
        if self._bitget_uses_uta():
            response = await self._call(
                "fetch_open_orders",
                lambda: client.fetch_open_orders(
                    symbol,
                    None,
                    None,
                    {"trigger": True, "type": "tpsl"},
                ),
            )
            entries = self._bitget_entry_list(response, "fetch_open_orders")
            return [
                entry
                for entry in entries
                if is_bitget_protection_entry(entry, position_id=position_id)
            ]
        entries = await self._bitget_open_entries(
            client,
            trigger=False,
            plan_type="profit_loss",
            symbol=symbol,
        )
        return [
            entry for entry in entries if is_bitget_protection_entry(entry, position_id=position_id)
        ]

    async def _bitget_cancel_protection_entries(
        self,
        client: Any,
        entries: list[Mapping[str, object]],
    ) -> None:
        """Cancel owned TPSL plan orders through the plan cancel endpoint."""
        uta = self._bitget_uses_uta()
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
                await self._call("cancel_order", cancel_one)
            except OrderNotFoundError:
                continue

    async def _await_bitget_protection_cancelled(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> None:
        """Confirm no owned TPSL order remains before a replacement."""
        for attempt in range(_PROTECTION_CANCEL_ATTEMPTS):
            remaining = await self._bitget_protection_entries(
                client, symbol=symbol, position_id=position_id
            )
            if not remaining:
                return
            if attempt + 1 < _PROTECTION_CANCEL_ATTEMPTS:
                await asyncio.sleep(_PROTECTION_CANCEL_INTERVAL_SECONDS)
        raise PlatformError(
            "Bitget protective orders did not cancel; refusing to place a replacement"
        )

    async def _bitget_clear_owned(
        self,
        client: Any,
        *,
        symbol: str,
        position_id: str,
    ) -> None:
        owned = await self._bitget_protection_entries(
            client, symbol=symbol, position_id=position_id
        )
        if not owned:
            return
        await self._bitget_cancel_protection_entries(client, owned)
        await self._await_bitget_protection_cancelled(
            client, symbol=symbol, position_id=position_id
        )

    async def _bitget_place_protection(
        self,
        client: Any,
        request: dict[str, object],
    ) -> None:
        """Submit one position TPSL request and reject a venue refusal."""
        if self._bitget_uses_uta():
            response = await self._call(
                "place_order",
                lambda: client.privateUtaPostV3TradePlaceStrategyOrder(request),
            )
            if not isinstance(response, Mapping) or not response.get("data"):
                raise PlatformError("CCXT UTA strategy-order response placed no protection")
            return
        response = await self._call(
            "place_order",
            lambda: client.privateMixPostV2MixOrderPlacePosTpsl(request),
        )
        if not isinstance(response, Mapping):
            raise PlatformError("CCXT place-pos-tpsl response is not a mapping")
        if not response.get("data"):
            raise PlatformError("CCXT place-pos-tpsl response placed no orders")

    async def _bitget_tpsl_request(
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
        """Translate a protective request for the active Bitget account API."""
        market = client.market(symbol)
        venue_symbol = market.get("id")
        if not isinstance(venue_symbol, str) or not venue_symbol.strip():
            raise PlatformError(f"Bitget market {symbol!r} has no venue id")
        settle = market.get("settleId")
        if not isinstance(settle, str) or not settle.strip():
            raise PlatformError(f"Bitget market {symbol!r} has no settle currency")
        settle = settle.strip().upper()
        if self._bitget_uses_uta():
            return build_bitget_uta_position_tpsl_request(
                position_id=position_id,
                venue_symbol=venue_symbol.strip(),
                product_type=f"{settle}-FUTURES",
                quantity=quantity,
                hedged=hedged,
                margin_mode=self._bitget_margin_mode(position_entry),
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
    def _bitget_margin_mode(entry: Mapping[str, object]) -> str | None:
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
    def _bitget_hedged(entry: Mapping[str, object]) -> bool:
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

    async def _modify_bitget_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: TpSlAttachment | None,
        stop_loss: TpSlAttachment | None,
        trigger_basis: TrailingBasis | None,
    ) -> None:
        """Set or reprice protection on one Bitget net position.

        Owned Classic TPSL plans or UTA TPSL strategy orders are cancelled and
        confirmed gone before replacement. An unmentioned side keeps its price
        and trigger type.
        """
        client = self._require_client()
        symbol = self._order_symbol(client, instrument)
        entry = await self._bitget_position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or _signed_position_quantity(entry) == 0:
            await self._bitget_clear_owned(client, symbol=symbol, position_id=position_id)
            raise OrderNotFoundError(position_id)
        quantity = _signed_position_quantity(entry)

        owned = await self._bitget_protection_entries(
            client, symbol=symbol, position_id=position_id
        )
        current = self._read_protection(owned, parse_bitget_protection_entry)
        take_profit_price = self._merged_protection_price(
            client, symbol, take_profit, current.take_profit
        )
        stop_loss_price = self._merged_protection_price(
            client, symbol, stop_loss, current.stop_loss
        )
        take_profit_basis = trigger_basis if take_profit is not None else current.take_profit_basis
        stop_loss_basis = trigger_basis if stop_loss is not None else current.stop_loss_basis

        await self._validate_protection_prices(
            instrument,
            quantity,
            take_profit=take_profit if take_profit is not None else current.take_profit,
            stop_loss=stop_loss if stop_loss is not None else current.stop_loss,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )
        await self._bitget_cancel_protection_entries(client, owned)
        await self._await_bitget_protection_cancelled(
            client, symbol=symbol, position_id=position_id
        )
        request = await self._bitget_tpsl_request(
            client,
            symbol,
            entry,
            position_id=position_id,
            quantity=quantity,
            hedged=self._bitget_hedged(entry),
            take_profit_price=take_profit_price,
            stop_loss_price=stop_loss_price,
            take_profit_basis=take_profit_basis,
            stop_loss_basis=stop_loss_basis,
        )
        await self._bitget_place_protection(client, request)

    async def _get_bitget_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
    ) -> tuple[TpSlAttachment | None, TpSlAttachment | None] | None:
        """Read protection from the owned TPSL plan orders for one position."""
        client = self._require_client()
        symbol = self._order_symbol(client, instrument)
        entry = await self._bitget_position_entry(client, symbol=symbol, position_id=position_id)
        if entry is None or _signed_position_quantity(entry) == 0:
            return None
        owned = await self._bitget_protection_entries(
            client, symbol=symbol, position_id=position_id
        )
        parsed = self._read_protection(owned, parse_bitget_protection_entry)
        return (parsed.take_profit, parsed.stop_loss)

    async def _clear_bitget_position_tpsl(
        self,
        instrument: Instrument,
        position_id: str,
        *,
        take_profit: bool,
        stop_loss: bool,
    ) -> None:
        """Clear the named protection sides on one Bitget net position.

        Only the named sides are removed; the kept side is re-placed through
        ``place-pos-tpsl`` while the position stays open. A flat position
        cancels every owned order and re-places nothing.
        """
        client = self._require_client()
        symbol = self._order_symbol(client, instrument)
        owned = await self._bitget_protection_entries(
            client, symbol=symbol, position_id=position_id
        )
        if not owned:
            return
        current = self._read_protection(owned, parse_bitget_protection_entry)
        clear_take_profit = take_profit and current.take_profit is not None
        clear_stop_loss = stop_loss and current.stop_loss is not None
        if not clear_take_profit and not clear_stop_loss:
            return
        remaining_take_profit = None if clear_take_profit else current.take_profit
        remaining_stop_loss = None if clear_stop_loss else current.stop_loss
        remaining_take_profit_basis = None if clear_take_profit else current.take_profit_basis
        remaining_stop_loss_basis = None if clear_stop_loss else current.stop_loss_basis

        entry = await self._bitget_position_entry(client, symbol=symbol, position_id=position_id)
        flat = entry is None or _signed_position_quantity(entry) == 0
        if not flat:
            assert entry is not None
            await self._validate_protection_prices(
                instrument,
                _signed_position_quantity(entry),
                take_profit=remaining_take_profit,
                stop_loss=remaining_stop_loss,
                take_profit_basis=remaining_take_profit_basis,
                stop_loss_basis=remaining_stop_loss_basis,
            )

        await self._bitget_cancel_protection_entries(client, owned)
        await self._await_bitget_protection_cancelled(
            client, symbol=symbol, position_id=position_id
        )
        if flat or (remaining_take_profit is None and remaining_stop_loss is None):
            return
        assert entry is not None
        request = await self._bitget_tpsl_request(
            client,
            symbol,
            entry,
            position_id=position_id,
            quantity=_signed_position_quantity(entry),
            hedged=self._bitget_hedged(entry),
            take_profit_price=self._protection_price(client, symbol, remaining_take_profit),
            stop_loss_price=self._protection_price(client, symbol, remaining_stop_loss),
            take_profit_basis=remaining_take_profit_basis,
            stop_loss_basis=remaining_stop_loss_basis,
        )
        await self._bitget_place_protection(client, request)

    def _entry_is_trigger(self, entry: Mapping[str, object]) -> bool:
        info = entry.get("info")
        if not isinstance(info, Mapping):
            return False
        if self._is_bitget:
            plan_type = info.get("planType")
            return isinstance(plan_type, str) and plan_type.strip() != ""
        algo_id = info.get("algoId")
        if isinstance(algo_id, str) and algo_id.strip():
            return True
        ord_type = info.get("ordType")
        return isinstance(ord_type, str) and ord_type in _OKX_ALGO_ORDER_TYPES

    def _resolution_for(
        self,
        entry: Mapping[str, object],
        client_order_id: str,
        *,
        exchange_id: str = "kraken",
    ) -> OrderResolution:
        return OrderResolution(
            kind=OrderResolutionKind.FOUND,
            result=parse_order_result(
                entry,
                client_order_id=client_order_id,
                fallback_time=datetime.now(UTC),
                exchange_id=exchange_id,
            ),
        )

    @staticmethod
    def _require_plain_limit_order(entry: Mapping[str, object]) -> None:
        raw_type: object = None
        info = entry.get("info")
        if isinstance(info, Mapping):
            description = info.get("descr")
            if isinstance(description, Mapping):
                raw_type = description.get("ordertype")
        if raw_type is not None:
            if raw_type != "limit":
                raise UnsupportedOrderTypeError(
                    f"Kraken spot can only amend plain limit orders, not {raw_type!r}"
                )
            return
        if entry.get("type") != "limit":
            raise UnsupportedOrderTypeError("Kraken spot can only amend plain limit orders")

    async def _close_client_quietly(self, client: Any) -> None:
        try:
            await client.close()
        except Exception:
            logger.exception("Failed to close a CCXT client after a failed connection attempt")

    def _publish_connection_state(self, connected: bool) -> None:
        self._event_bus.publish(
            ConnectionStateEvent(
                event_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                adapter_name=self.platform_name,
                account_id=self.account_id,
                correlation_id=None,
                connected=connected,
            )
        )


def _load_ccxt_module(module_name: str) -> ModuleType:
    try:
        return import_module(module_name)
    except ImportError as exc:
        raise PlatformConnectionError(
            "The CCXT adapter requires the ccxt extra: "
            "pip install 'unified-trading-execution[ccxt]'"
        ) from exc
