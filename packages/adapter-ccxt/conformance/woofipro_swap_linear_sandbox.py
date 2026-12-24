"""WOOFi Pro USDC margined linear swap testnet conformance pass.

This is a manual, operator run harness for the ``woofipro/swap/linear/
sandbox`` profile. It reads credentials from the environment and never
prints them:

    WOOFI_TESTNET_ACCOUNT_ID   Orderly account id (shown on the API-key page)
    WOOFI_TESTNET_API_KEY      Orderly ed25519 public key
    WOOFI_TESTNET_API_SECRET   Orderly ed25519 private key (base58)

WOOFi Pro testnet is the Orderly EVM testnet
(``testnet-api-evm.orderly.org``) reached through CCXT sandbox mode; the
account id travels as ``accountId`` for the ``orderly-account-id`` header.
The profile is intentionally absent from the shipped
``DEFAULT_PROFILE_REGISTRY`` until a certification record exists, so this
harness builds an explicit ``CcxtProfileRegistry`` that certifies every
capability for the run.

WOOFi Pro specifics this pass is shaped around:

* two order spaces coexist — regular ``order_id`` orders and algo
  ``algo_order_id`` orders; trigger orders ride ``POST /v1/algo/order``
  through the ``triggerPrice`` param and are read through
  ``algo/orders``, ``algo/order/{id}``, and ``algo/client/order/{cid}``,
  never the regular order listings;
* the client id travels in ``client_order_id`` as the 32 lowercase hex of
  the core UUID and echoes back on create, listings, and stream pushes;
* unified STOP and STOP_LIMIT map onto algo orders through the
  ``triggerPrice`` param; the venue reclassifies the stored ``algo_type``
  by direction, so intent lives in trigger price, side, and reduce only —
  never in the stored type;
* position rows are signed ``position_qty`` entries with a stable
  position-event ``timestamp`` and no venue id, so the behavior
  synthesizes ``<symbol>:<timestamp>`` identity that survives direction
  flips and restarts;
* position protection is venue native — one ``POSITIONAL_TP_SL`` algo
  order per position carries ``CLOSE_POSITION`` take profit and stop loss
  legs under ``MARK_PRICE``; there are no owned client-id legs, so
  protection fills join under venue order ids instead;
* the private order, algo order, position, and trade channels push real
  updates, but the balance channel never pushes on order flow, so
  balances stay REST authoritative.

Read only by default. Pass ``--execute`` to place and cancel orders; add
``--market-order`` to place a small market order so a fill can be joined.
Pass ``--streams`` to validate private stream delivery, ``--protection``
to open one position and exercise the position TP/SL contract, ``--trailing``
for core synthetic trailing over the position protection, ``--trigger-fire``
to prove the fired trigger fill join, and ``--restart-backfill`` to prove a
fresh adapter backfills fills after a restart on a flat book. ``--streams``
runs standalone and must not be combined with ``--execute`` or
``--market-order``.

Every step prints one ``PASS``, ``FAIL``, or ``SKIP`` line. The exit code is
non zero when any check fails. Resting orders are cancelled on exit and any
position opened by a pass is closed on the way out.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import uuid
from collections.abc import Callable, Mapping
from contextlib import suppress
from datetime import UTC, datetime
from decimal import ROUND_CEILING, Decimal, InvalidOperation
from typing import Any

from unified_trading_execution.ccxt import CcxtAdapter, CcxtConfig, CcxtEnvironment
from unified_trading_execution.ccxt.markets import instrument_from_market
from unified_trading_execution.ccxt.probe import probe_ccxt
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CcxtProfileRegistry,
    CertificationStatus,
    ExchangeProfileKey,
    ProfileCapability,
    ProfileCertification,
)
from unified_trading_execution.errors import InvalidOrderError, OrderNotFoundError
from unified_trading_execution.events import (
    BalanceUpdateEvent,
    EventBus,
    FillEvent,
    OrderStatusEvent,
    PositionUpdateEvent,
)
from unified_trading_execution.state.halt import HaltStateMachine
from unified_trading_execution.state.store import SQLiteStateStore
from unified_trading_execution.trailing.manager import TrailingManager
from unified_trading_execution.trailing.types import (
    ProtectionLevel,
    ProtectionLevelType,
    TrailingBasis,
    TrailingMode,
    TrailingOffsetType,
    TrailingPhase,
    TrailingRequest,
    TrailingSpec,
)
from unified_trading_execution.types.enums import OrderSide, OrderStatus, OrderType, TimeInForce
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.market_data import Ticker
from unified_trading_execution.types.order import (
    OrderRecoveryContext,
    OrderResolutionKind,
    OrderResult,
    OrderSubmissionIntent,
    TpSlAttachment,
    UnifiedOrder,
)
from unified_trading_execution.types.position import Position

_CREDENTIALS = (
    "WOOFI_TESTNET_ACCOUNT_ID",
    "WOOFI_TESTNET_API_KEY",
    "WOOFI_TESTNET_API_SECRET",
)
# ETH leads: on the Orderly USDC linear testnet the BTC book's bid side was
# observed empty (best bid ~10% under mark), so market sells hit the venue's
# price-range protection and cancel outright. ETH books run deeper two-sided.
_PREFERRED_SYMBOLS = (
    "ETH/USDC:USDC",
    "BTC/USDC:USDC",
    "SOL/USDC:USDC",
    "DOGE/USDC:USDC",
    "XRP/USDC:USDC",
)

# The woofipro profile stays out of DEFAULT_PROFILE_REGISTRY until its
# certification record exists; the harness certifies it explicitly for the run.
_WOOFI_PROFILE_KEY = ExchangeProfileKey(
    "woofipro", CcxtMarketType.SWAP, "linear", CcxtEnvironment.SANDBOX
)
_CONFORMANCE_REGISTRY = CcxtProfileRegistry(
    (
        ProfileCertification(
            key=_WOOFI_PROFILE_KEY,
            status=CertificationStatus.MOCK_TESTED,
            capabilities=frozenset(ProfileCapability),
        ),
    )
)


class Report:
    """Collect pass, fail, and skip lines and the process exit code."""

    def __init__(self) -> None:
        self.failures = 0

    def check(self, name: str, passed: bool, detail: str) -> None:
        label = "PASS" if passed else "FAIL"
        if not passed:
            self.failures += 1
        print(f"{label} {name}: {detail}")

    def skip(self, name: str, detail: str) -> None:
        print(f"SKIP {name}: {detail}")

    def info(self, name: str, detail: str) -> None:
        print(f"INFO {name}: {detail}")

    @property
    def exit_code(self) -> int:
        return 1 if self.failures else 0


def _error(exc: BaseException) -> str:
    text = str(exc).strip().replace("\n", " ")
    if len(text) > 300:
        text = text[:297] + "..."
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__


class _StreamCollector:
    """Record the normalized events the adapter publishes on its event bus."""

    def __init__(self, bus: EventBus) -> None:
        self.orders: list[OrderStatusEvent] = []
        self.fills: list[FillEvent] = []
        self.balances: list[BalanceUpdateEvent] = []
        self.positions: list[PositionUpdateEvent] = []
        bus.subscribe(OrderStatusEvent, self.orders.append)
        bus.subscribe(FillEvent, self.fills.append)
        bus.subscribe(BalanceUpdateEvent, self.balances.append)
        bus.subscribe(PositionUpdateEvent, self.positions.append)

    def order_statuses(self, client_order_id: str) -> list[OrderStatus]:
        return [
            event.order.status
            for event in self.orders
            if event.order.client_order_id == client_order_id
        ]

    def fill_ids(self, client_order_id: str) -> list[str]:
        return [
            event.fill.platform_fill_id
            for event in self.fills
            if event.fill.client_order_id == client_order_id
        ]


def _status_names(statuses: list[OrderStatus]) -> str:
    names = ",".join(status.value for status in statuses)
    return names or "none"


async def _wait_for(
    predicate: Callable[[], bool],
    *,
    timeout: float,
    interval: float = 0.1,
) -> bool:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return predicate()


def _load_config(report: Report) -> CcxtConfig | None:
    missing = [name for name in _CREDENTIALS if not os.environ.get(name, "").strip()]
    if missing:
        report.check("credentials", False, f"missing environment variables: {', '.join(missing)}")
        return None
    return CcxtConfig(
        exchange_id="woofipro",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.SANDBOX,
        api_key=os.environ["WOOFI_TESTNET_API_KEY"].strip(),
        api_secret=os.environ["WOOFI_TESTNET_API_SECRET"].strip(),
        account_id=os.environ["WOOFI_TESTNET_ACCOUNT_ID"].strip(),
        account_mode="net",
    )


def _make_adapter(config: CcxtConfig, bus: EventBus | None = None) -> CcxtAdapter:
    if bus is None:
        return CcxtAdapter(config, profile_registry=_CONFORMANCE_REGISTRY)
    return CcxtAdapter(config, event_bus=bus, profile_registry=_CONFORMANCE_REGISTRY)


def _market_candidates(client: Any) -> list[dict[str, Any]]:
    markets = getattr(client, "markets", {})
    candidates: list[dict[str, Any]] = []
    for market in markets.values():
        if not isinstance(market, dict):
            continue
        if market.get("type") != "swap" or market.get("linear") is not True:
            continue
        if market.get("active") is False:
            continue
        size = market.get("contractSize")
        if size is None:
            continue
        try:
            parsed = Decimal(str(size))
        except InvalidOperation:
            continue
        if parsed <= 0:
            continue
        candidates.append(market)
    return candidates


async def _select_instrument(
    adapter: CcxtAdapter, override: str | None, report: Report
) -> Instrument | None:
    client = adapter._require_client()
    if override:
        market = next(
            (
                entry
                for entry in getattr(client, "markets", {}).values()
                if entry.get("symbol") == override or entry.get("id") == override
            ),
            None,
        )
        if market is None:
            report.check("instrument", False, f"symbol {override!r} is not a loaded market")
            return None
        try:
            return instrument_from_market(market)
        except Exception as exc:
            report.check("instrument", False, _error(exc))
            return None

    candidates = _market_candidates(client)
    candidates.sort(
        key=lambda market: (
            _PREFERRED_SYMBOLS.index(market["symbol"])
            if market.get("symbol") in _PREFERRED_SYMBOLS
            else len(_PREFERRED_SYMBOLS),
            str(market.get("symbol")),
        )
    )
    skipped = 0
    for market in candidates:
        try:
            instrument = instrument_from_market(market)
            await adapter.fetch_instrument_spec(instrument)
        except Exception:
            skipped += 1
            continue
        report.info("instrument", f"{market.get('symbol')} multiplier={instrument.multiplier}")
        if skipped:
            report.info("instrument.skipped", f"{skipped} markets could not be represented")
        return instrument

    report.check("instrument", False, "no representable linear swap market was found")
    return None


async def _effective_quantity(
    client: Any, instrument: Instrument, requested: Decimal, report: Report
) -> Decimal:
    """Raise *requested* to the market's amount and cost minimums.

    WOOFi Pro enforces a minimum order amount and a $10 minimum notional
    per instrument. ``--quantity`` stays a floor and the venue minimum is
    applied on top, rounded up to the market's amount step.
    """
    market = next(
        (
            entry
            for entry in getattr(client, "markets", {}).values()
            if isinstance(entry, dict) and entry.get("symbol") == instrument.platform_symbol
        ),
        None,
    )
    if market is None:
        return requested
    limits = market.get("limits") or {}
    needed = requested
    amount_min = _limit_min(limits.get("amount"))
    if amount_min is not None:
        needed = max(needed, amount_min)
    cost_min = _limit_min(limits.get("cost"))
    if cost_min is not None:
        try:
            ticker = await client.fetch_ticker(instrument.platform_symbol)
            price = ticker.get("last") or ticker.get("mark") or ticker.get("bid")
            if price:
                needed = max(needed, Decimal(str(cost_min)) / Decimal(str(price)) * Decimal("1.1"))
        except Exception:
            pass
    step = _amount_step(market)
    if step is not None and step > 0:
        needed = (needed / step).to_integral_value(rounding=ROUND_CEILING) * step
    if needed != requested:
        report.info(
            "quantity",
            f"requested={requested} effective={needed} (venue minimums applied)",
        )
    return needed


def _limit_min(limit: object) -> Decimal | None:
    if not isinstance(limit, Mapping):
        return None
    raw = limit.get("min")
    if raw is None:
        return None
    try:
        parsed = Decimal(str(raw))
    except InvalidOperation:
        return None
    return parsed if parsed > 0 else None


def _amount_step(market: Mapping[str, Any]) -> Decimal | None:
    precision = market.get("precision")
    if not isinstance(precision, Mapping):
        return None
    raw = precision.get("amount")
    if raw is None:
        return None
    try:
        return Decimal(str(raw))
    except InvalidOperation:
        return None


def _mid_price(ticker: Any) -> Decimal | None:
    return ticker.mid if ticker is not None else None


async def _place_and_cancel(
    adapter: CcxtAdapter,
    order: UnifiedOrder,
    label: str,
    report: Report,
) -> OrderResult | None:
    submitted_at = datetime.now(UTC)
    try:
        result = await adapter.place_order(order)
    except Exception as exc:
        report.check(f"{label}.place", False, _error(exc))
        return None
    report.check(
        f"{label}.place",
        result.status in (OrderStatus.PENDING, OrderStatus.OPEN, OrderStatus.PARTIALLY_FILLED),
        f"status={result.status.value} id={result.platform_order_id}",
    )

    try:
        found = await adapter.get_order_by_client_id(order.client_order_id)
    except Exception as exc:
        report.check(f"{label}.lookup", False, _error(exc))
        found = None
    report.check(
        f"{label}.lookup",
        found is not None
        and result.platform_order_id in (None, found.platform_order_id)
        and found.status in (OrderStatus.OPEN, OrderStatus.PARTIALLY_FILLED),
        (
            f"found={found is not None} "
            f"status={found.status.value if found else None} "
            f"id={found.platform_order_id if found else None}"
        ),
    )

    try:
        open_orders = await adapter.fetch_open_orders()
    except Exception as exc:
        report.check(f"{label}.open_listing", False, _error(exc))
    else:
        report.check(
            f"{label}.open_listing",
            order.client_order_id in open_orders,
            f"open_orders={len(open_orders)}",
        )

    client_order_id = order.client_order_id
    if client_order_id is None:
        report.check(f"{label}.recover", False, "order has no client order id")
        return

    intent = OrderSubmissionIntent.from_order(
        order,
        client_order_id=client_order_id,
        correlation_id=str(uuid.uuid4()),
        submitted_at=submitted_at,
    )
    try:
        resolution = await adapter.recover_order(OrderRecoveryContext(intent=intent))
    except Exception as exc:
        report.check(f"{label}.recover", False, _error(exc))
    else:
        recovered = resolution.result
        report.check(
            f"{label}.recover",
            resolution.kind is OrderResolutionKind.FOUND
            and recovered is not None
            and recovered.client_order_id == order.client_order_id,
            f"kind={resolution.kind.value}",
        )

    try:
        canceled = await adapter.cancel_order(order.client_order_id)
    except Exception as exc:
        report.check(f"{label}.cancel", False, _error(exc))
        return result
    report.check(
        f"{label}.cancel",
        canceled.status is OrderStatus.CANCELLED,
        f"status={canceled.status.value}",
    )

    try:
        after = await adapter.get_order_by_client_id(order.client_order_id)
    except Exception as exc:
        report.check(f"{label}.cancel_readback", False, _error(exc))
    else:
        report.check(
            f"{label}.cancel_readback",
            after is not None and after.status is OrderStatus.CANCELLED,
            f"status={after.status.value if after else None}",
        )
    return result


async def _read_account(adapter: CcxtAdapter, report: Report) -> None:
    try:
        balances = await adapter.fetch_balances()
    except Exception as exc:
        report.check("balances", False, _error(exc))
    else:
        detail = ", ".join(
            f"{currency} free={balance.free} used={balance.used} total={balance.total}"
            for currency, balance in sorted(balances.items())
        )
        report.info("balances", f"currencies={len(balances)}; {detail}")
    try:
        positions = await adapter.fetch_positions()
    except Exception as exc:
        report.check("positions", False, _error(exc))
    else:
        report.info("positions", f"open_legs={len(positions)}")


async def _await_status(
    adapter: CcxtAdapter,
    client_order_id: str | None,
    accepted: tuple[OrderStatus, ...],
    *,
    label: str,
    report: Report,
    attempts: int = 10,
) -> OrderResult | None:
    """Poll a submitted order until its read back reaches an accepted status.

    A market order create response may carry no venue state, so the placement
    result can be ``PENDING`` by design. The read back is what proves the fill.
    """
    if not client_order_id:
        report.check(label, False, "order has no client order id")
        return None
    last: OrderResult | None = None
    for attempt in range(attempts):
        try:
            last = await adapter.get_order_by_client_id(client_order_id)
        except Exception as exc:
            report.check(label, False, _error(exc))
            return None
        if last is not None and last.status in accepted:
            report.check(label, True, f"status={last.status.value}")
            return last
        if attempt + 1 < attempts:
            await asyncio.sleep(1)
    report.check(label, False, f"status={last.status.value if last else None}")
    return last


async def _close_position(
    adapter: CcxtAdapter,
    instrument: Instrument,
    side: OrderSide,
    quantity: Decimal,
    *,
    label: str,
    report: Report,
    attempts: int = 5,
) -> OrderResult | None:
    """Place a reduce-only market close, retrying venue-side cancels.

    Orderly cancels a market order outright when the matching price would
    exceed its price-range protection, which the thin testnet book triggers
    often. A cancelled close carries no fill, so re-placing is safe; only
    ``CANCELLED`` retries — ``REJECTED``/``EXPIRED`` would not heal.
    """
    detail = "no attempt"
    for attempt in range(1, attempts + 1):
        close = UnifiedOrder(
            instrument=instrument,
            order_type=OrderType.MARKET,
            side=side,
            quantity=quantity,
            time_in_force=TimeInForce.GTC,
            client_order_id=str(uuid.uuid4()),
            reduce_only=True,
        )
        try:
            await adapter.place_order(close)
        except Exception as exc:
            detail = f"place error: {_error(exc)}"
            break
        result: OrderResult | None = None
        for _ in range(10):
            try:
                result = await adapter.get_order_by_client_id(close.client_order_id)
            except Exception:
                result = None
            if result is not None and result.status in (
                OrderStatus.FILLED,
                OrderStatus.PARTIALLY_FILLED,
                OrderStatus.CANCELLED,
                OrderStatus.REJECTED,
                OrderStatus.EXPIRED,
            ):
                break
            await asyncio.sleep(1)
        status = result.status if result is not None else None
        if status in (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED):
            report.check(label, True, f"status={status.value} attempt={attempt}")
            return result
        detail = f"status={status.value if status is not None else None} attempt={attempt}"
        if status != OrderStatus.CANCELLED:
            break
        await asyncio.sleep(3)
    report.check(label, False, detail)
    return None


async def _fill_pass(
    adapter: CcxtAdapter,
    instrument: Instrument,
    quantity: Decimal,
    report: Report,
) -> None:
    client_order_id = str(uuid.uuid4())
    started_at = datetime.now(UTC)
    order = UnifiedOrder(
        instrument=instrument,
        order_type=OrderType.MARKET,
        side=OrderSide.BUY,
        quantity=quantity,
        time_in_force=TimeInForce.GTC,
        client_order_id=client_order_id,
    )
    try:
        result = await adapter.place_order(order)
    except Exception as exc:
        report.check("fill.market_place", False, _error(exc))
        return
    report.check(
        "fill.market_place",
        result.status
        in (
            OrderStatus.PENDING,
            OrderStatus.OPEN,
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
        ),
        f"status={result.status.value} id={result.platform_order_id}",
    )
    await _await_status(
        adapter,
        order.client_order_id,
        (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED),
        label="fill.market_status",
        report=report,
    )

    fills: dict[str, Any] = {}
    for _ in range(10):
        try:
            fills = await adapter.fetch_fills(since=started_at)
        except Exception as exc:
            report.check("fill.fetch", False, _error(exc))
            break
        if fills.get(client_order_id):
            break
        await asyncio.sleep(1)
    matched = fills.get(client_order_id, [])
    report.check(
        "fill.join",
        bool(matched),
        (
            f"fills={len(matched)} platform_fill_id="
            f"{matched[0].platform_fill_id if matched else None}"
        ),
    )

    await _close_position(
        adapter,
        instrument,
        OrderSide.SELL,
        quantity,
        label="fill.close",
        report=report,
    )


async def _stream_pass(
    adapter: CcxtAdapter,
    instrument: Instrument,
    quantity: Decimal,
    resting: list[str],
    collector: _StreamCollector,
    report: Report,
) -> None:
    """Validate private stream delivery with a resting and a market order."""
    try:
        ticker = await adapter.fetch_ticker(instrument)
    except Exception as exc:
        report.check("stream.ticker", False, _error(exc))
        return
    mid = _mid_price(ticker)
    if mid is None or mid <= 0:
        report.check("stream.ticker", False, "no mid, last, or mark price")
        return
    report.info("stream.ticker", f"mid={mid}")
    report.check("stream.connected", adapter.streams_connected, "supervisor running")

    limit = UnifiedOrder(
        instrument=instrument,
        order_type=OrderType.LIMIT,
        side=OrderSide.BUY,
        quantity=quantity,
        time_in_force=TimeInForce.GTC,
        client_order_id=str(uuid.uuid4()),
        price=mid * Decimal("0.97"),
    )
    limit_id = limit.client_order_id or ""
    resting.append(limit_id)
    try:
        await adapter.place_order(limit)
    except Exception as exc:
        report.check("stream.order_place", False, _error(exc))
        return
    opened = await _wait_for(
        lambda: OrderStatus.OPEN in collector.order_statuses(limit_id), timeout=20
    )
    report.check(
        "stream.order_open",
        opened,
        f"statuses={_status_names(collector.order_statuses(limit_id))}",
    )

    try:
        await adapter.cancel_order(limit_id)
    except Exception as exc:
        report.check("stream.order_cancel", False, _error(exc))
    else:
        resting.remove(limit_id)
        cancelled = await _wait_for(
            lambda: OrderStatus.CANCELLED in collector.order_statuses(limit_id), timeout=20
        )
        report.check(
            "stream.order_cancel",
            cancelled,
            f"statuses={_status_names(collector.order_statuses(limit_id))}",
        )

    # Algo trigger orders stream on the algo order channel. A buy stop
    # limit parked ten percent above the market cannot fire inside the
    # pass, so its open and cancel lifecycle is what the channel must show.
    trigger = UnifiedOrder(
        instrument=instrument,
        order_type=OrderType.STOP_LIMIT,
        side=OrderSide.BUY,
        quantity=quantity,
        time_in_force=TimeInForce.GTC,
        client_order_id=str(uuid.uuid4()),
        price=mid * Decimal("1.11"),
        stop_price=mid * Decimal("1.10"),
    )
    trigger_id = trigger.client_order_id or ""
    resting.append(trigger_id)
    try:
        await adapter.place_order(trigger)
    except Exception as exc:
        report.check("stream.trigger_place", False, _error(exc))
    else:
        trigger_open = await _wait_for(
            lambda: OrderStatus.OPEN in collector.order_statuses(trigger_id), timeout=20
        )
        report.check(
            "stream.trigger_open",
            trigger_open,
            f"statuses={_status_names(collector.order_statuses(trigger_id))}",
        )
        try:
            await adapter.cancel_order(trigger_id)
        except Exception as exc:
            report.check("stream.trigger_cancel", False, _error(exc))
        else:
            resting.remove(trigger_id)
            trigger_cancelled = await _wait_for(
                lambda: OrderStatus.CANCELLED in collector.order_statuses(trigger_id),
                timeout=20,
            )
            report.check(
                "stream.trigger_cancel",
                trigger_cancelled,
                f"statuses={_status_names(collector.order_statuses(trigger_id))}",
            )

    buy = UnifiedOrder(
        instrument=instrument,
        order_type=OrderType.MARKET,
        side=OrderSide.BUY,
        quantity=quantity,
        time_in_force=TimeInForce.GTC,
        client_order_id=str(uuid.uuid4()),
    )
    try:
        await adapter.place_order(buy)
    except Exception as exc:
        report.check("stream.market_place", False, _error(exc))
        return
    buy_id = buy.client_order_id or ""
    filled = await _wait_for(
        lambda: OrderStatus.FILLED in collector.order_statuses(buy_id), timeout=20
    )
    report.check(
        "stream.order_filled",
        filled,
        f"statuses={_status_names(collector.order_statuses(buy_id))}",
    )
    # The private trade channel pushes every execution with the client id
    # echo, so the market fill must arrive as a FillEvent.
    fill_seen = await _wait_for(lambda: bool(collector.fill_ids(buy_id)), timeout=20)
    report.check(
        "stream.fill",
        fill_seen,
        f"fill_events={len(collector.fill_ids(buy_id))}",
    )

    close_result = await _close_position(
        adapter,
        instrument,
        OrderSide.SELL,
        quantity,
        label="stream.close",
        report=report,
    )
    if close_result is None or close_result.client_order_id is None:
        return
    close_id = close_result.client_order_id
    close_filled = await _wait_for(
        lambda: OrderStatus.FILLED in collector.order_statuses(close_id), timeout=20
    )
    report.check(
        "stream.close_filled",
        close_filled,
        f"statuses={_status_names(collector.order_statuses(close_id))}",
    )
    close_fill_seen = await _wait_for(lambda: bool(collector.fill_ids(close_id)), timeout=20)
    report.check(
        "stream.close_fill",
        close_fill_seen,
        f"fill_events={len(collector.fill_ids(close_id))}",
    )

    # The positions channel pushes full rows on every mutation, including
    # the flat row after the close, so position updates must arrive.
    position_seen = await _wait_for(
        lambda: any(
            event.position.instrument.platform_symbol == instrument.platform_symbol
            for event in collector.positions
        ),
        timeout=20,
    )
    report.check(
        "stream.position",
        position_seen,
        f"position_events={len(collector.positions)}",
    )

    # The balance channel exists but never pushed during verified order
    # flow, and the behavior opts out of subscribing it, so no
    # BalanceUpdateEvent is expected; REST fetch_balances stays authoritative.
    report.skip(
        "stream.balance",
        "balance channel does not push on order flow; REST stays authoritative",
    )
    report.check("stream.still_connected", adapter.streams_connected, "supervisor running")


def _attachment_price(attachment: TpSlAttachment | None) -> Decimal | None:
    return None if attachment is None else attachment.trigger_price


def _tpsl_detail(read: tuple[TpSlAttachment | None, TpSlAttachment | None] | None) -> str:
    if read is None:
        return "None"
    take_profit, stop_loss = read
    return f"take_profit={_attachment_price(take_profit)} stop_loss={_attachment_price(stop_loss)}"


def _sides_match(
    read: tuple[TpSlAttachment | None, TpSlAttachment | None] | None,
    *,
    take_profit: Decimal | None,
    stop_loss: Decimal | None,
) -> bool:
    if read is None:
        return take_profit is None and stop_loss is None
    return _attachment_price(read[0]) == take_profit and _attachment_price(read[1]) == stop_loss


def _symbol_fills(fills: Mapping[str, list[Any]], symbol: str, exclude: set[str]) -> list[Any]:
    """Return fills for *symbol* whose join key is not an excluded client id.

    WOOFi Pro protection legs and fired trigger children carry no client
    order id of their own, so their fills join under venue order ids
    (``ccxt-`` keys or a inherited echo). Matching by instrument keeps the
    assertion honest without guessing the join key shape.
    """
    matched: list[Any] = []
    for key, rows in fills.items():
        if key in exclude:
            continue
        for fill in rows:
            fill_instrument = getattr(fill, "instrument", None)
            platform = getattr(fill_instrument, "platform_symbol", None)
            if platform == symbol:
                matched.append(fill)
    return matched


async def _await_open_position(
    adapter: CcxtAdapter, symbol: str, *, timeout: float = 20.0
) -> tuple[Position | None, BaseException | None]:
    """Poll until the venue reports an open leg with an id for *symbol*."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    error: BaseException | None = None
    while loop.time() < deadline:
        try:
            positions = await adapter.fetch_positions()
        except Exception as exc:
            error = exc
        else:
            error = None
            match = next(
                (entry for entry in positions if entry.instrument.platform_symbol == symbol),
                None,
            )
            if match is not None and match.position_id:
                return match, None
        await asyncio.sleep(1)
    return None, error


async def _protection_pass(
    adapter: CcxtAdapter,
    instrument: Instrument,
    quantity: Decimal,
    report: Report,
) -> None:
    """Exercise the position TP/SL set, get, and clear contract end to end."""
    capability = adapter.position_protection_capability(instrument)
    report.check("protection.capability", capability.supported, f"supported={capability.supported}")
    if not capability.supported:
        return

    symbol = instrument.platform_symbol
    if symbol is None:
        report.check("protection.symbol", False, "instrument has no platform symbol")
        return
    try:
        positions = await adapter.fetch_positions()
    except Exception as exc:
        report.check("protection.flat", False, _error(exc))
        return
    open_legs = [entry for entry in positions if entry.instrument.platform_symbol == symbol]
    report.check(
        "protection.flat",
        not open_legs,
        f"open_legs={len(open_legs)}" if open_legs else "no open leg",
    )
    if open_legs:
        return

    try:
        ticker = await adapter.fetch_ticker(instrument)
    except Exception as exc:
        report.check("protection.ticker", False, _error(exc))
        return
    mid = _mid_price(ticker)
    if mid is None or mid <= 0:
        report.check("protection.ticker", False, "no mid, last, or mark price")
        return
    report.info("protection.ticker", f"mid={mid}")

    for side_name, open_side, close_side in (
        ("long", OrderSide.BUY, OrderSide.SELL),
        ("short", OrderSide.SELL, OrderSide.BUY),
    ):
        await _protection_side(
            adapter,
            instrument,
            symbol,
            mid,
            quantity,
            side_name=side_name,
            open_side=open_side,
            close_side=close_side,
            report=report,
        )


async def _protection_side(
    adapter: CcxtAdapter,
    instrument: Instrument,
    symbol: str,
    mid: Decimal,
    quantity: Decimal,
    *,
    side_name: str,
    open_side: OrderSide,
    close_side: OrderSide,
    report: Report,
) -> None:
    """Exercise the position TP/SL set, get, and clear contract on one side."""
    client = adapter._require_client()
    # A long protects below market with the stop and above with the take
    # profit; a short mirrors both.
    direction = Decimal("-1") if open_side is OrderSide.BUY else Decimal("1")
    stop_price = Decimal(
        adapter._format_price(client, symbol, mid * (Decimal("1") + Decimal("0.10") * direction))
    )
    take_profit_price = Decimal(
        adapter._format_price(client, symbol, mid * (Decimal("1") - Decimal("0.10") * direction))
    )
    label = f"protection.{side_name}"

    position: Position | None = None
    position_id: str | None = None
    try:
        opened = UnifiedOrder(
            instrument=instrument,
            order_type=OrderType.MARKET,
            side=open_side,
            quantity=quantity,
            time_in_force=TimeInForce.GTC,
            client_order_id=str(uuid.uuid4()),
        )
        try:
            await adapter.place_order(opened)
        except Exception as exc:
            report.check(f"{label}.open", False, _error(exc))
            return
        await _await_status(
            adapter,
            opened.client_order_id,
            (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED),
            label=f"{label}.open_status",
            report=report,
        )
        position, error = await _await_open_position(adapter, symbol)
        if position is None or position.position_id is None:
            detail = _error(error) if error is not None else "venue reported no position id"
            report.check(f"{label}.open", False, detail)
            return
        position_id = position.position_id
        report.check(
            f"{label}.open",
            True,
            f"position_id={position_id} quantity={position.quantity}",
        )

        try:
            empty = await adapter.get_position_tpsl(instrument, position_id)
        except Exception as exc:
            report.check(f"{label}.get_empty", False, _error(exc))
            return
        report.check(f"{label}.get_empty", empty == (None, None), f"read={_tpsl_detail(empty)}")

        try:
            await adapter.modify_position_tpsl(
                instrument,
                position_id,
                stop_loss=TpSlAttachment(trigger_price=stop_price),
                trigger_basis=TrailingBasis.MARK,
            )
            stop_read = await adapter.get_position_tpsl(instrument, position_id)
        except Exception as exc:
            report.check(f"{label}.stop_set", False, _error(exc))
            return
        report.check(
            f"{label}.stop_set",
            _sides_match(stop_read, take_profit=None, stop_loss=stop_price),
            f"read={_tpsl_detail(stop_read)}",
        )

        try:
            await adapter.modify_position_tpsl(
                instrument,
                position_id,
                take_profit=TpSlAttachment(trigger_price=take_profit_price),
                trigger_basis=TrailingBasis.MARK,
            )
            both_read = await adapter.get_position_tpsl(instrument, position_id)
        except Exception as exc:
            report.check(f"{label}.take_profit_set", False, _error(exc))
            return
        report.check(
            f"{label}.take_profit_set",
            _sides_match(both_read, take_profit=take_profit_price, stop_loss=stop_price),
            f"read={_tpsl_detail(both_read)}",
        )

        try:
            mirror = await adapter.fetch_open_orders()
        except Exception as exc:
            report.check(f"{label}.mirror_clean", False, _error(exc))
        else:
            report.check(
                f"{label}.mirror_clean",
                not mirror,
                f"open_orders={len(mirror)}; protective orders stay out of the mirror",
            )

        try:
            await adapter.clear_position_tpsl(instrument, position_id, stop_loss=True)
            stop_cleared = await adapter.get_position_tpsl(instrument, position_id)
        except Exception as exc:
            report.check(f"{label}.clear_stop", False, _error(exc))
            return
        report.check(
            f"{label}.clear_stop",
            _sides_match(stop_cleared, take_profit=take_profit_price, stop_loss=None),
            f"read={_tpsl_detail(stop_cleared)}",
        )

        try:
            await adapter.clear_position_tpsl(instrument, position_id, take_profit=True)
            cleared = await adapter.get_position_tpsl(instrument, position_id)
        except Exception as exc:
            report.check(f"{label}.clear_take_profit", False, _error(exc))
            return
        report.check(
            f"{label}.clear_take_profit",
            cleared == (None, None),
            f"read={_tpsl_detail(cleared)}",
        )
    finally:
        if position_id is not None:
            try:
                await adapter.clear_position_tpsl(
                    instrument, position_id, take_profit=True, stop_loss=True
                )
            except Exception as exc:
                report.info(f"{label}.clear_cleanup", _error(exc))
        if position is not None:
            await _close_position(
                adapter,
                instrument,
                close_side,
                abs(position.quantity),
                label=f"{label}.close",
                report=report,
            )


async def _trailing_pass(
    adapter: CcxtAdapter,
    instrument: Instrument,
    quantity: Decimal,
    report: Report,
) -> None:
    """Prove core synthetic trailing over position protection end to end."""
    capability = adapter.position_protection_capability(instrument)
    report.check(
        "trailing.protection_capability", capability.supported, f"supported={capability.supported}"
    )
    if not capability.supported:
        return

    symbol = instrument.platform_symbol
    if symbol is None:
        report.check("trailing.symbol", False, "instrument has no platform symbol")
        return
    try:
        positions = await adapter.fetch_positions()
    except Exception as exc:
        report.check("trailing.flat", False, _error(exc))
        return
    open_legs = [entry for entry in positions if entry.instrument.platform_symbol == symbol]
    report.check(
        "trailing.flat",
        not open_legs,
        f"open_legs={len(open_legs)}" if open_legs else "no open leg",
    )
    if open_legs:
        return

    try:
        ticker = await adapter.fetch_ticker(instrument)
    except Exception as exc:
        report.check("trailing.ticker", False, _error(exc))
        return
    mid = _mid_price(ticker)
    if mid is None or mid <= 0:
        report.check("trailing.ticker", False, "no mid, last, or mark price")
        return
    report.info("trailing.ticker", f"mid={mid}")

    position: Position | None = None
    position_id: str | None = None
    store: SQLiteStateStore | None = None
    try:
        opened = UnifiedOrder(
            instrument=instrument,
            order_type=OrderType.MARKET,
            side=OrderSide.BUY,
            quantity=quantity,
            time_in_force=TimeInForce.GTC,
            client_order_id=str(uuid.uuid4()),
        )
        try:
            await adapter.place_order(opened)
        except Exception as exc:
            report.check("trailing.open", False, _error(exc))
            return
        await _await_status(
            adapter,
            opened.client_order_id,
            (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED),
            label="trailing.open_status",
            report=report,
        )
        position, error = await _await_open_position(adapter, symbol)
        if position is None or position.position_id is None:
            detail = _error(error) if error is not None else "venue reported no position id"
            report.check("trailing.open", False, detail)
            return
        position_id = position.position_id
        report.check(
            "trailing.open",
            True,
            f"position_id={position_id} quantity={position.quantity}",
        )

        store = SQLiteStateStore(":memory:")
        await store.initialize()
        await store.upsert_position(position)

        async def reserve_rate_limit() -> bool:
            return True

        manager = TrailingManager(
            adapter,
            store,
            halt_machine=HaltStateMachine(),
            reserve_rate_limit=reserve_rate_limit,
            event_bus=EventBus(),
        )
        trailing_spec = TrailingSpec(
            offset_type=TrailingOffsetType.PERCENT,
            offset=Decimal("2"),
            take_profit=ProtectionLevel(type=ProtectionLevelType.PERCENT, value=Decimal("5")),
        )
        try:
            state = await manager.attach(
                TrailingRequest(instrument, trailing_spec, position_id=position_id)
            )
        except Exception as exc:
            report.check("trailing.attach", False, _error(exc))
            return
        if state is None:
            report.check("trailing.attach", False, "manager returned no trailing state")
            return
        report.check(
            "trailing.attach",
            state.mode is TrailingMode.SYNTHETIC and state.phase is TrailingPhase.ARMED,
            (
                f"mode={state.mode.value} phase={state.phase.value} "
                f"stop={state.current_stop} take_profit={state.current_take_profit}"
            ),
        )

        try:
            armed = await adapter.get_position_tpsl(instrument, position_id)
        except Exception as exc:
            report.check("trailing.attach_protection", False, _error(exc))
            return
        report.check(
            "trailing.attach_protection",
            _sides_match(
                armed, take_profit=state.current_take_profit, stop_loss=state.current_stop
            ),
            f"read={_tpsl_detail(armed)}",
        )

        initial_stop = state.current_stop
        # The engine reprices on a ticker cadence, never immediately after
        # attach. A short settle lets the fresh plan order become cancelable at
        # the venue.
        await asyncio.sleep(2.0)
        # The adapter refuses a stop on the wrong side of the live market before
        # it cancels the current protection. Read the real quote and derive a
        # synthetic tick whose implied stop sits between the initial stop and the
        # live price, so the ratchet raises the stop while staying below what
        # the venue accepts.
        try:
            real = await adapter.fetch_ticker(instrument)
        except Exception as exc:
            report.check("trailing.ratchet", False, _error(exc))
            return
        real_prices: list[Decimal] = []
        if real is not None:
            real_prices = [
                price for price in (real.last, real.mark) if price is not None and price > 0
            ]
        real_reference = min(real_prices) if real_prices else None
        if initial_stop is None or real_reference is None or real_reference <= initial_stop:
            report.check(
                "trailing.ratchet",
                False,
                f"market {real_reference} cannot ratchet a stop at {initial_stop}",
            )
            return
        target_stop = initial_stop + (real_reference - initial_stop) * Decimal("0.5")
        basis_hint = target_stop / (1 - Decimal("0.02"))
        bumped = Ticker(last=basis_hint, bid=basis_hint, ask=basis_hint, mark=basis_hint)
        try:
            updated = await manager.on_ticker(state.trailing_id, bumped)
        except Exception as exc:
            report.check("trailing.ratchet", False, _error(exc))
            return
        if (
            updated is not None
            and updated.current_stop is not None
            and initial_stop is not None
            and updated.current_stop > initial_stop
        ):
            advanced = True
            detail = (
                f"stop={updated.current_stop} initial={initial_stop} "
                f"reprices={updated.reprice_count}"
            )
        else:
            advanced = False
            try:
                after_read = await adapter.get_position_tpsl(instrument, position_id)
            except Exception as exc:
                after_detail = _error(exc)
            else:
                after_detail = _tpsl_detail(after_read)
            detail = (
                f"stop={updated.current_stop if updated else None} "
                f"phase={updated.phase.value if updated else None} "
                f"error={updated.last_error if updated else None} "
                f"protection={after_detail}"
            )
        report.check("trailing.ratchet", advanced, detail)
        if updated is None:
            return

        try:
            repriced = await adapter.get_position_tpsl(instrument, position_id)
        except Exception as exc:
            report.check("trailing.ratchet_protection", False, _error(exc))
            return
        report.check(
            "trailing.ratchet_protection",
            _sides_match(
                repriced,
                take_profit=updated.current_take_profit,
                stop_loss=updated.current_stop,
            ),
            f"read={_tpsl_detail(repriced)}",
        )

        try:
            mirror = await adapter.fetch_open_orders()
        except Exception as exc:
            report.check("trailing.mirror_clean", False, _error(exc))
        else:
            report.check(
                "trailing.mirror_clean",
                not mirror,
                f"open_orders={len(mirror)}; protective orders stay out of the mirror",
            )

        try:
            cancelled = await manager.cancel(state.trailing_id, clear_protection=True)
        except Exception as exc:
            report.check("trailing.cancel", False, _error(exc))
            return
        report.check(
            "trailing.cancel",
            cancelled.phase is TrailingPhase.CANCELLED,
            f"phase={cancelled.phase.value}",
        )

        try:
            cleared = await adapter.get_position_tpsl(instrument, position_id)
        except Exception as exc:
            report.check("trailing.cancel_clear", False, _error(exc))
            return
        report.check(
            "trailing.cancel_clear",
            cleared == (None, None),
            f"read={_tpsl_detail(cleared)}",
        )
    finally:
        if store is not None:
            await store.close()
        if position_id is not None:
            try:
                await adapter.clear_position_tpsl(
                    instrument, position_id, take_profit=True, stop_loss=True
                )
            except Exception as exc:
                report.info("trailing.clear_cleanup", _error(exc))
        if position is not None:
            await _close_position(
                adapter,
                instrument,
                OrderSide.SELL,
                abs(position.quantity),
                label="trailing.close",
                report=report,
            )


async def _trigger_fire_pass(
    adapter: CcxtAdapter,
    instrument: Instrument,
    quantity: Decimal,
    timeout: float,
    offset: Decimal,
    report: Report,
) -> None:
    """Prove a fired WOOFi Pro trigger joins its fill.

    The position is bracketed in both directions: a submitted STOP_LIMIT
    rests below market on the mark price basis and a take profit leg of the
    native ``POSITIONAL_TP_SL`` structure rests above market through
    ``modify_position_tpsl``. Whichever side price moves first fires and
    closes the position; the survivor is cancelled afterwards. A fired
    trigger transitions to FILLED (or the position goes flat for the take
    leg) and the trade rows join back through the venue order id map —
    the submitted client id when the venue echoes it, a venue order id key
    when it does not.
    """
    if OrderType.STOP_LIMIT not in adapter.supported_order_types():
        report.skip("trigger_fire.supported", "STOP_LIMIT orders are not advertised")
        return

    symbol = instrument.platform_symbol
    if symbol is None:
        report.check("trigger_fire.symbol", False, "instrument has no platform symbol")
        return
    try:
        positions = await adapter.fetch_positions()
    except Exception as exc:
        report.check("trigger_fire.flat", False, _error(exc))
        return
    open_legs = [entry for entry in positions if entry.instrument.platform_symbol == symbol]
    report.check(
        "trigger_fire.flat",
        not open_legs,
        f"open_legs={len(open_legs)}" if open_legs else "no open leg",
    )
    if open_legs:
        return

    try:
        ticker = await adapter.fetch_ticker(instrument)
    except Exception as exc:
        report.check("trigger_fire.ticker", False, _error(exc))
        return
    mid = _mid_price(ticker)
    if mid is None or mid <= 0:
        report.check("trigger_fire.ticker", False, "no mid, last, or mark price")
        return
    report.info("trigger_fire.ticker", f"mid={mid}")

    position: Position | None = None
    position_id: str | None = None
    trigger_id: str | None = None
    outcome: str | None = None
    trigger_cancelled = False
    try:
        opened = UnifiedOrder(
            instrument=instrument,
            order_type=OrderType.MARKET,
            side=OrderSide.BUY,
            quantity=quantity,
            time_in_force=TimeInForce.GTC,
            client_order_id=str(uuid.uuid4()),
        )
        try:
            await adapter.place_order(opened)
        except Exception as exc:
            report.check("trigger_fire.open", False, _error(exc))
            return
        await _await_status(
            adapter,
            opened.client_order_id,
            (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED),
            label="trigger_fire.open_status",
            report=report,
        )
        position, error = await _await_open_position(adapter, symbol)
        if position is None or position.position_id is None:
            detail = _error(error) if error is not None else "venue reported no position id"
            report.check("trigger_fire.open", False, detail)
            return
        report.check(
            "trigger_fire.open",
            True,
            f"position_id={position.position_id} quantity={position.quantity}",
        )

        position_id = position.position_id
        client = adapter._require_client()
        order_symbol = adapter._order_symbol(client, instrument)
        ref = ticker.last if ticker.last is not None and ticker.last > 0 else mid
        started_at = datetime.now(UTC)
        trigger_price = Decimal(
            adapter._format_price(client, order_symbol, ref * (Decimal("1") - offset))
        )
        # A sell stop limit's limit leg must sit at or below the trigger so
        # it still crosses once the mark fires it.
        limit_price = Decimal(
            adapter._format_price(client, order_symbol, trigger_price * (Decimal("1") - offset))
        )
        trigger = UnifiedOrder(
            instrument=instrument,
            order_type=OrderType.STOP_LIMIT,
            side=OrderSide.SELL,
            quantity=abs(position.quantity),
            time_in_force=TimeInForce.GTC,
            client_order_id=str(uuid.uuid4()),
            price=limit_price,
            stop_price=trigger_price,
            reduce_only=True,
        )
        trigger_id = trigger.client_order_id
        try:
            placed = await adapter.place_order(trigger)
        except Exception as exc:
            report.check("trigger_fire.place", False, _error(exc))
            return
        report.check(
            "trigger_fire.place",
            placed.status in (OrderStatus.PENDING, OrderStatus.OPEN),
            f"status={placed.status.value} trigger={trigger_price} mid={mid}",
        )
        # Bracket the upside through the position take profit leg so a move
        # in either direction closes the position; the survivor is cancelled
        # once one side fires. The take leg must sit above the market at
        # attach time, so the reference price is re-read each attempt — the
        # ticker snapshot from before the open can already be stale.
        take_profit_price = Decimal("0")
        take_error: Exception | None = None
        for _attempt in range(4):
            try:
                fresh = await adapter.fetch_ticker(instrument)
                fresh_ref = fresh.last if fresh.last is not None and fresh.last > 0 else None
                if fresh_ref is None:
                    fresh_mid = _mid_price(fresh)
                    fresh_ref = fresh_mid if fresh_mid is not None and fresh_mid > 0 else ref
            except Exception:
                fresh_ref = ref
            take_profit_price = Decimal(
                adapter._format_price(client, order_symbol, fresh_ref * (Decimal("1") + offset))
            )
            try:
                await adapter.modify_position_tpsl(
                    instrument,
                    position_id,
                    take_profit=TpSlAttachment(trigger_price=take_profit_price),
                    trigger_basis=TrailingBasis.MARK,
                )
                take_error = None
                break
            except InvalidOrderError as exc:
                take_error = exc
                await asyncio.sleep(1)
            except Exception as exc:
                take_error = exc
                break
        if take_error is not None:
            report.check("trigger_fire.take_place", False, _error(take_error))
            return
        report.check(
            "trigger_fire.take_place",
            True,
            f"take_profit={take_profit_price} ref={ref}",
        )

        # The stop leg reports FILLED once the trigger crosses and the limit
        # leg executes; the take leg shows up as the position going flat.
        # Poll both until one side wins or the deadline passes.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        last_status: OrderStatus | None = None
        while loop.time() < deadline and outcome is None:
            try:
                current = await adapter.get_order_by_client_id(trigger_id or "")
            except Exception as exc:
                report.check("trigger_fire.poll", False, _error(exc))
                return
            if current is not None:
                last_status = current.status
                if current.status is OrderStatus.FILLED:
                    outcome = "stop"
            if outcome is None:
                try:
                    legs = [
                        entry
                        for entry in await adapter.fetch_positions()
                        if entry.instrument.platform_symbol == symbol
                    ]
                    if not legs:
                        outcome = "take"
                except Exception:
                    pass
            if outcome is None:
                await asyncio.sleep(5)
        report.check(
            "trigger_fire.fired",
            outcome is not None,
            (
                f"via={outcome} status={last_status.value if last_status else None} "
                f"waited={timeout:.0f}s"
            ),
        )
        if outcome is None:
            return

        if outcome == "take":
            # The take profit leg fired first; the submitted stop trigger is
            # the survivor and must be cancelled. A trigger that fired at the
            # same moment is already resolved venue side.
            try:
                await adapter.cancel_order(trigger_id or "")
                trigger_cancelled = True
            except OrderNotFoundError:
                trigger_cancelled = True
                report.info(
                    "trigger_fire.survivor_cancel",
                    "resting stop trigger already resolved venue side",
                )
            except Exception as exc:
                report.check("trigger_fire.survivor_cancel", False, _error(exc))
                return
            else:
                report.check(
                    "trigger_fire.survivor_cancel",
                    True,
                    "resting stop trigger cancelled after take leg fired",
                )

        # Protection legs and fired trigger children carry no client id of
        # their own, so fills join under venue order id keys; the trigger's
        # own client id is tried first. The wait is for the venue's own fill
        # latency; flatness is the deterministic signal but order history
        # lags the position endpoint slightly.
        matched: list[Any] = []
        last_fill_keys: list[str] = []
        join_pending = False
        flat = outcome == "take"
        flat_since: float | None = loop.time() if flat else None
        fill_deadline = loop.time() + 300
        while loop.time() < fill_deadline and not matched:
            try:
                fills = await adapter.fetch_fills(since=started_at)
                last_fill_keys = list(fills.keys())
                # A ``ccxt-`` key is a fill whose order id has not joined a
                # listing yet; the wait continues while any fill is still
                # unjoined.
                join_pending = any(key.startswith("ccxt-") for key in fills)
                matched = fills.get(trigger_id or "", [])
                if not matched:
                    matched = _symbol_fills(fills, symbol, exclude={opened.client_order_id or ""})
            except Exception as exc:
                report.check("trigger_fire.fill_fetch", False, _error(exc))
                break
            try:
                legs = [
                    entry
                    for entry in await adapter.fetch_positions()
                    if entry.instrument.platform_symbol == symbol
                ]
                flat = not legs
            except Exception:
                flat = False
            now = loop.time()
            if flat and flat_since is None:
                flat_since = now
            if flat_since is not None and now - flat_since > 90 and not join_pending:
                break
            await asyncio.sleep(2)
        report.check(
            "trigger_fire.fill_join",
            bool(matched),
            (
                f"fills={len(matched)} platform_fill_id="
                f"{matched[0].platform_fill_id if matched else None} "
                f"keys={last_fill_keys[:6]} via={outcome}"
            ),
        )

        flat_deadline = loop.time() + 60
        while not flat and loop.time() < flat_deadline:
            try:
                legs = [
                    entry
                    for entry in await adapter.fetch_positions()
                    if entry.instrument.platform_symbol == symbol
                ]
                flat = not legs
            except Exception:
                flat = False
            if flat:
                break
            await asyncio.sleep(2)
        report.check(
            "trigger_fire.position_flat",
            flat,
            "position closed by the triggered child" if flat else "position still open",
        )
        position = None
    finally:
        if trigger_id is not None and outcome != "stop" and not trigger_cancelled:
            try:
                await adapter.cancel_order(trigger_id)
                report.info("trigger_fire.cleanup", f"cancelled resting trigger {trigger_id}")
            except OrderNotFoundError:
                pass
            except Exception as exc:
                report.info("trigger_fire.cleanup", f"trigger not cancelled: {_error(exc)}")
        if position_id is not None:
            try:
                await adapter.clear_position_tpsl(
                    instrument, position_id, take_profit=True, stop_loss=True
                )
            except Exception as exc:
                report.info("trigger_fire.cleanup_tpsl", _error(exc))
        if position is not None:
            await _close_position(
                adapter,
                instrument,
                OrderSide.SELL,
                abs(position.quantity),
                label="trigger_fire.close",
                report=report,
            )


async def _restart_backfill_pass(
    adapter: CcxtAdapter,
    config: CcxtConfig,
    instrument: Instrument,
    quantity: Decimal,
    timeout: float,
    offset: Decimal,
    report: Report,
) -> None:
    """Prove fills backfill on a fresh adapter with an empty book.

    Phase one opens a long and rests a reduce only sell stop limit just
    below the market plus a take profit leg on the position protection,
    then disconnects before the venue is expected to resolve them. Phase
    two connects a brand new adapter with no order refs, hints, or open
    orders and polls ``fetch_fills`` until the fired leg's execution joins
    back through the venue order id map — the trigger's client id when the
    venue echoes it, a venue order id key when it does not.
    """
    if OrderType.STOP_LIMIT not in adapter.supported_order_types():
        report.skip("restart_backfill.supported", "STOP_LIMIT orders are not advertised")
        return

    symbol = instrument.platform_symbol
    if symbol is None:
        report.check("restart_backfill.symbol", False, "instrument has no platform symbol")
        return
    try:
        positions = await adapter.fetch_positions()
    except Exception as exc:
        report.check("restart_backfill.flat", False, _error(exc))
        return
    open_legs = [entry for entry in positions if entry.instrument.platform_symbol == symbol]
    report.check(
        "restart_backfill.flat",
        not open_legs,
        f"open_legs={len(open_legs)}" if open_legs else "no open leg",
    )
    if open_legs:
        return

    try:
        ticker = await adapter.fetch_ticker(instrument)
    except Exception as exc:
        report.check("restart_backfill.ticker", False, _error(exc))
        return
    mid = _mid_price(ticker)
    if mid is None or mid <= 0:
        report.check("restart_backfill.ticker", False, "no mid, last, or mark price")
        return
    report.info("restart_backfill.ticker", f"mid={mid}")

    started_at = datetime.now(UTC)
    open_id: str | None = None
    trigger_id: str | None = None
    position_id: str | None = None
    position: Position | None = None
    restarted: CcxtAdapter | None = None
    try:
        opened = UnifiedOrder(
            instrument=instrument,
            order_type=OrderType.MARKET,
            side=OrderSide.BUY,
            quantity=quantity,
            time_in_force=TimeInForce.GTC,
            client_order_id=str(uuid.uuid4()),
        )
        try:
            await adapter.place_order(opened)
        except Exception as exc:
            report.check("restart_backfill.open", False, _error(exc))
            return
        open_id = opened.client_order_id
        await _await_status(
            adapter,
            open_id,
            (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED),
            label="restart_backfill.open_status",
            report=report,
        )
        position, error = await _await_open_position(adapter, symbol)
        if position is None or position.position_id is None:
            detail = _error(error) if error is not None else "venue reported no position id"
            report.check("restart_backfill.open", False, detail)
            return
        report.check(
            "restart_backfill.open",
            True,
            f"position_id={position.position_id} quantity={position.quantity}",
        )

        position_id = position.position_id
        client = adapter._require_client()
        order_symbol = adapter._order_symbol(client, instrument)
        ref = ticker.last if ticker.last is not None and ticker.last > 0 else mid
        trigger_price = Decimal(
            adapter._format_price(client, order_symbol, ref * (Decimal("1") - offset))
        )
        limit_price = Decimal(
            adapter._format_price(client, order_symbol, trigger_price * (Decimal("1") - offset))
        )
        take_profit_price = Decimal(
            adapter._format_price(client, order_symbol, ref * (Decimal("1") + offset))
        )
        trigger = UnifiedOrder(
            instrument=instrument,
            order_type=OrderType.STOP_LIMIT,
            side=OrderSide.SELL,
            quantity=abs(position.quantity),
            time_in_force=TimeInForce.GTC,
            client_order_id=str(uuid.uuid4()),
            price=limit_price,
            stop_price=trigger_price,
            reduce_only=True,
        )
        trigger_id = trigger.client_order_id
        try:
            await adapter.place_order(trigger)
        except Exception as exc:
            report.check("restart_backfill.place", False, _error(exc))
            return
        report.check(
            "restart_backfill.place",
            True,
            f"trigger={trigger_price} mid={mid}",
        )
        try:
            await adapter.modify_position_tpsl(
                instrument,
                position_id,
                take_profit=TpSlAttachment(trigger_price=take_profit_price),
                trigger_basis=TrailingBasis.MARK,
            )
        except Exception as exc:
            report.check("restart_backfill.take_place", False, _error(exc))
            return
        report.check(
            "restart_backfill.take_place",
            True,
            f"take_profit={take_profit_price} ref={ref}",
        )

        # Simulate the engine dying with both triggers still resting.
        await adapter.disconnect()
        report.info("restart_backfill.disconnect", "adapter down with trigger resting")

        fresh = _make_adapter(config)
        restarted = fresh
        try:
            await fresh.connect()
        except Exception as exc:
            report.check("restart_backfill.reconnect", False, _error(exc))
            return
        report.check(
            "restart_backfill.reconnect",
            fresh.is_connected,
            "fresh adapter connected" if fresh.is_connected else "not connected",
        )

        # The venue resolves the trigger while the first adapter is down.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        flat = False
        while loop.time() < deadline and not flat:
            try:
                legs = [
                    entry
                    for entry in await fresh.fetch_positions()
                    if entry.instrument.platform_symbol == symbol
                ]
                flat = not legs
            except Exception:
                flat = False
            if not flat:
                await asyncio.sleep(5)
        report.check(
            "restart_backfill.fired_flat",
            flat,
            (
                "trigger resolved while the adapter was down"
                if flat
                else f"position still open after {timeout:.0f}s"
            ),
        )

        # Both fills join through the venue order id map — the open order's
        # fill and the fired trigger's fill, whose listing row keeps the
        # ``clientOrderId`` echo in whichever space it settled.
        try:
            fills = await fresh.fetch_fills(since=started_at)
        except Exception as exc:
            report.check("restart_backfill.open_fill", False, _error(exc))
        else:
            matched_open = fills.get(open_id or "", [])
            report.check(
                "restart_backfill.open_fill",
                bool(matched_open),
                (f"fills={len(matched_open)} keys={list(fills)[:6]} want={open_id}"),
            )

        matched_trigger: list[Any] = []
        last_keys: list[str] = []
        listing_deadline = loop.time() + timeout
        while loop.time() < listing_deadline and not matched_trigger:
            try:
                fills = await fresh.fetch_fills(since=started_at)
                last_keys = list(fills.keys())
                matched_trigger = fills.get(trigger_id or "", [])
                if not matched_trigger:
                    # Either bracket may have fired; venue-side legs carry
                    # no client id, so match by instrument instead.
                    matched_trigger = _symbol_fills(fills, symbol, exclude={open_id or ""})
            except Exception as exc:
                report.check("restart_backfill.fill_fetch", False, _error(exc))
                break
            report.info(
                "restart_backfill.poll",
                f"fills={len(matched_trigger)} keys={last_keys[:6]}",
            )
            if matched_trigger:
                break
            await asyncio.sleep(15)
        report.check(
            "restart_backfill.trigger_fill",
            bool(matched_trigger),
            (
                f"fills={len(matched_trigger)} platform_fill_id="
                f"{matched_trigger[0].platform_fill_id if matched_trigger else None} "
                f"keys={last_keys[:6]} want={trigger_id}"
            ),
        )
        position = None
    finally:
        if restarted is not None and restarted.is_connected:
            with suppress(Exception):
                await restarted.cancel_order(trigger_id or "")
            if position_id is not None:
                with suppress(Exception):
                    # Flat or not, this cancels any protection still resting.
                    await restarted.clear_position_tpsl(
                        instrument,
                        position_id,
                        take_profit=True,
                        stop_loss=True,
                    )
            try:
                legs = [
                    entry
                    for entry in await restarted.fetch_positions()
                    if entry.instrument.platform_symbol == symbol
                ]
                if legs:
                    await _close_position(
                        restarted,
                        instrument,
                        OrderSide.SELL,
                        sum((abs(entry.quantity) for entry in legs), Decimal("0")),
                        label="restart_backfill.close",
                        report=report,
                    )
            except Exception as exc:
                report.check("restart_backfill.close", False, _error(exc))
            with suppress(Exception):
                await restarted.disconnect()
            position = None
        if not adapter.is_connected:
            with suppress(Exception):
                await adapter.connect()


async def _cleanup(adapter: CcxtAdapter, client_order_ids: list[str], report: Report) -> None:
    for client_order_id in reversed(client_order_ids):
        try:
            await adapter.cancel_order(client_order_id)
            report.info("cleanup.cancel", f"cancelled {client_order_id}")
        except Exception as exc:
            report.info("cleanup.cancel", f"{client_order_id} not cancelled: {_error(exc)}")


async def _run(args: argparse.Namespace) -> int:
    report = Report()
    config = _load_config(report)
    if config is None:
        return report.exit_code

    collector: _StreamCollector | None = None
    bus: EventBus | None = None
    if args.streams:
        bus = EventBus()
        collector = _StreamCollector(bus)
    adapter = _make_adapter(config, bus)
    resting: list[str] = []
    try:
        try:
            await adapter.connect()
        except Exception as exc:
            report.check("connect", False, _error(exc))
            return report.exit_code
        report.check("connect", adapter.is_connected, f"account={adapter.account_id}")

        instrument = await _select_instrument(adapter, args.symbol, report)
        if instrument is None:
            return report.exit_code

        quantity = await _effective_quantity(
            adapter._require_client(), instrument, args.quantity, report
        )

        try:
            probe = await probe_ccxt(adapter, instruments=[instrument])
        except Exception as exc:
            report.check("probe", False, _error(exc))
        else:
            for row in probe.as_rows():
                report.info(f"probe.{row['check']}", f"{row['status']} {row['detail']}")

        await _read_account(adapter, report)

        if args.streams:
            assert collector is not None
            await _stream_pass(adapter, instrument, quantity, resting, collector, report)
            await _read_account(adapter, report)
            return report.exit_code

        if args.protection:
            await _protection_pass(adapter, instrument, quantity, report)
            await _read_account(adapter, report)
            return report.exit_code

        if args.trailing:
            await _trailing_pass(adapter, instrument, quantity, report)
            await _read_account(adapter, report)
            return report.exit_code

        if args.trigger_fire:
            await _trigger_fire_pass(
                adapter,
                instrument,
                quantity,
                args.trigger_fire_timeout,
                args.trigger_fire_offset,
                report,
            )
            await _read_account(adapter, report)
            return report.exit_code

        if args.restart_backfill:
            await _restart_backfill_pass(
                adapter,
                config,
                instrument,
                quantity,
                args.trigger_fire_timeout,
                args.trigger_fire_offset,
                report,
            )
            await _read_account(adapter, report)
            return report.exit_code

        if not args.execute:
            report.skip("order_pass", "read only; pass --execute to place and cancel orders")
            return report.exit_code

        try:
            ticker = await adapter.fetch_ticker(instrument)
        except Exception as exc:
            report.check("ticker", False, _error(exc))
            return report.exit_code
        mid = _mid_price(ticker)
        if mid is None or mid <= 0:
            report.check("ticker", False, "no mid, last, or mark price")
            return report.exit_code
        report.info("ticker", f"mid={mid}")

        limit = UnifiedOrder(
            instrument=instrument,
            order_type=OrderType.LIMIT,
            side=OrderSide.BUY,
            quantity=quantity,
            time_in_force=TimeInForce.GTC,
            client_order_id=str(uuid.uuid4()),
            price=mid * Decimal("0.97"),
        )
        resting.append(limit.client_order_id or "")
        await _place_and_cancel(adapter, limit, "regular", report)
        resting.remove(limit.client_order_id or "")

        if OrderType.STOP_LIMIT not in adapter.supported_order_types():
            report.skip(
                "trigger",
                "this profile does not accept trigger orders",
            )
            report.skip("trigger_fill_join", "a fired trigger depends on market movement")
        else:
            try:
                trigger_ticker = await adapter.fetch_ticker(instrument)
            except Exception as exc:
                report.check("trigger.reference", False, _error(exc))
                return report.exit_code
            trigger_mid = _mid_price(trigger_ticker)
            if trigger_mid is None or trigger_mid <= 0:
                report.check("trigger.reference", False, "no mid, last, or mark price")
                return report.exit_code
            client = adapter._require_client()
            symbol = adapter._order_symbol(client, instrument)
            # WOOFi Pro trigger orders evaluate on the mark price basis, so
            # reference the last trade when present and fall back to mid.
            ref = (
                trigger_ticker.last
                if trigger_ticker.last is not None and trigger_ticker.last > 0
                else trigger_mid
            )
            formatted_trigger_price = adapter._format_price(client, symbol, ref * Decimal("1.03"))
            # A buy stop limit's limit leg must sit at or above the trigger
            # so it still crosses once the mark fires it.
            formatted_limit_price = adapter._format_price(
                client, symbol, Decimal(formatted_trigger_price) * Decimal("1.001")
            )

            trigger = UnifiedOrder(
                instrument=instrument,
                order_type=OrderType.STOP_LIMIT,
                side=OrderSide.BUY,
                quantity=quantity,
                time_in_force=TimeInForce.GTC,
                client_order_id=str(uuid.uuid4()),
                price=Decimal(formatted_limit_price),
                stop_price=Decimal(formatted_trigger_price),
            )
            resting.append(trigger.client_order_id or "")
            report.info(
                "trigger.reference",
                (
                    f"last={trigger_ticker.last} mark={trigger_ticker.mark} "
                    f"mid={trigger_mid} trigger={formatted_trigger_price}"
                ),
            )
            await _place_and_cancel(adapter, trigger, "trigger", report)
            resting.remove(trigger.client_order_id or "")

        if args.market_order:
            await _fill_pass(adapter, instrument, quantity, report)
        else:
            report.skip("fill_pass", "pass --market-order to place a market order and join a fill")
            report.skip(
                "trigger_fill_join",
                "pass --trigger-fire to prove the fired trigger fill join in place",
            )

        await _read_account(adapter, report)
        return report.exit_code
    finally:
        await _cleanup(adapter, resting, report)
        try:
            await adapter.disconnect()
        except Exception as exc:
            report.info("disconnect", _error(exc))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbol", help="CCXT unified symbol or venue id; default is discovered")
    parser.add_argument(
        "--quantity",
        type=Decimal,
        default=Decimal("0.001"),
        help="minimum order size in base units; raised automatically to satisfy venue minimums",
    )
    parser.add_argument(
        "--execute", action="store_true", help="place and cancel orders; off is read only"
    )
    parser.add_argument(
        "--market-order",
        action="store_true",
        help="place a small market order and confirm a fill joins; implies --execute",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--streams",
        action="store_true",
        help="validate private streams for the profile; places and cancels orders",
    )
    mode.add_argument(
        "--protection",
        action="store_true",
        help="open one position and exercise the position TP/SL contract; implies --execute",
    )
    mode.add_argument(
        "--trailing",
        action="store_true",
        help="open one position and exercise synthetic trailing; implies --execute",
    )
    mode.add_argument(
        "--trigger-fire",
        action="store_true",
        help="open a position and prove a fired trigger's fill joins back to its client id",
    )
    mode.add_argument(
        "--restart-backfill",
        action="store_true",
        help=(
            "open a position, rest a trigger, disconnect, and prove a fresh "
            "adapter backfills the fills through the order id map"
        ),
    )
    parser.add_argument(
        "--trigger-fire-timeout",
        type=float,
        default=300.0,
        help="seconds to wait for the resting stop to fire (default 300)",
    )
    parser.add_argument(
        "--trigger-fire-offset",
        type=Decimal,
        default=Decimal("0.001"),
        help=(
            "trigger distance from the reference price as a fraction on BOTH "
            "sides of the bracket, e.g. 0.0005 for 0.05%% (default 0.001)"
        ),
    )
    args = parser.parse_args(argv)
    if args.streams and (args.execute or args.market_order):
        parser.error(
            "--streams runs standalone; do not combine it with --execute or --market-order"
        )
    if (
        args.market_order
        or args.protection
        or args.trailing
        or args.trigger_fire
        or args.restart_backfill
    ):
        args.execute = True
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
