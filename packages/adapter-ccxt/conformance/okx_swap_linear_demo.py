"""OKX linear swap demo conformance pass.

This is a manual, operator run harness for the ``okx/swap/linear/demo`` profile.
It reads credentials from the environment and never prints them:

    OKX_DEMO_API_KEY
    OKX_DEMO_API_SECRET
    OKX_DEMO_PASSPHRASE

The account must be in net position mode, which is the only mode the profile
permits. Read only by default. Pass ``--execute`` to place and cancel orders;
add ``--market-order`` to place a small market order so a fill can be joined.
Pass ``--streams`` to validate private streams against a candidate profile.

Every step prints one ``PASS``, ``FAIL``, or ``SKIP`` line. The exit code is
non zero when any check fails. Resting orders are cancelled on exit.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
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
from unified_trading_execution.events import (
    BalanceUpdateEvent,
    EventBus,
    FillEvent,
    OrderStatusEvent,
    PositionUpdateEvent,
)
from unified_trading_execution.types.enums import OrderSide, OrderStatus, OrderType, TimeInForce
from unified_trading_execution.types.instrument import Instrument
from unified_trading_execution.types.order import (
    OrderRecoveryContext,
    OrderResolutionKind,
    OrderResult,
    OrderSubmissionIntent,
    UnifiedOrder,
)

_CREDENTIALS = ("OKX_DEMO_API_KEY", "OKX_DEMO_API_SECRET", "OKX_DEMO_PASSPHRASE")
_PREFERRED_SYMBOLS = (
    "DOGE/USDT:USDT",
    "XRP/USDT:USDT",
    "TRX/USDT:USDT",
    "ADA/USDT:USDT",
    "SOL/USDT:USDT",
    "BTC/USDT:USDT",
)

_STREAM_CANDIDATE_CAPABILITIES = frozenset(
    {
        ProfileCapability.ORDER_TYPES,
        ProfileCapability.CLIENT_ORDER_ID,
        ProfileCapability.POSITION_IDENTITY,
        ProfileCapability.RECONCILIATION,
        ProfileCapability.MARKET_DATA,
        ProfileCapability.STREAMS,
    }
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


def _candidate_registry() -> CcxtProfileRegistry:
    """A local registry that certifies streams for the profile under review.

    The shipped profile keeps streams disabled until this run passes. Passing a
    local registry lets the harness build ``ccxt.pro`` without changing the
    shipped allowlist before the evidence exists.
    """
    key = ExchangeProfileKey("okx", CcxtMarketType.SWAP, "linear", CcxtEnvironment.DEMO)
    return CcxtProfileRegistry(
        (
            ProfileCertification(
                key=key,
                status=CertificationStatus.SANDBOX_VALIDATED,
                capabilities=_STREAM_CANDIDATE_CAPABILITIES,
                account_modes=frozenset({"net"}),
                notes="Streams candidate under review.",
            ),
        )
    )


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


def _status_names(statuses: list[OrderStatus]) -> str:
    names = ",".join(status.value for status in statuses)
    return names or "none"


def _load_config(report: Report) -> CcxtConfig | None:
    missing = [name for name in _CREDENTIALS if not os.environ.get(name, "").strip()]
    if missing:
        report.check("credentials", False, f"missing environment variables: {', '.join(missing)}")
        return None
    return CcxtConfig(
        exchange_id="okx",
        market_type=CcxtMarketType.SWAP,
        subtype="linear",
        environment=CcxtEnvironment.DEMO,
        api_key=os.environ["OKX_DEMO_API_KEY"],
        api_secret=os.environ["OKX_DEMO_API_SECRET"],
        password=os.environ["OKX_DEMO_PASSPHRASE"],
        account_mode="net",
    )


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
        if parsed <= 0 or parsed != parsed.to_integral_value():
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

    intent = OrderSubmissionIntent.from_order(
        order,
        client_order_id=order.client_order_id,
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
        report.info("balances", f"currencies={len(balances)}")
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

    A market order create response carries no venue state, so the placement
    result is ``PENDING`` by design. The read back is what proves the fill.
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

    close = UnifiedOrder(
        instrument=instrument,
        order_type=OrderType.MARKET,
        side=OrderSide.SELL,
        quantity=quantity,
        time_in_force=TimeInForce.GTC,
        client_order_id=str(uuid.uuid4()),
        reduce_only=True,
    )
    try:
        closed = await adapter.place_order(close)
    except Exception as exc:
        report.check("fill.close", False, _error(exc))
        return
    report.check(
        "fill.close",
        closed.status
        in (
            OrderStatus.PENDING,
            OrderStatus.OPEN,
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
        ),
        f"status={closed.status.value} id={closed.platform_order_id}",
    )
    await _await_status(
        adapter,
        close.client_order_id,
        (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED),
        label="fill.close_status",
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
    seen_fill = await _wait_for(lambda: bool(collector.fill_ids(buy_id)), timeout=20)
    fill_ids = collector.fill_ids(buy_id)
    report.check(
        "stream.fill",
        seen_fill,
        f"platform_fill_id={fill_ids[0] if fill_ids else None}",
    )

    positioned = await _wait_for(lambda: bool(collector.positions), timeout=20)
    report.check("stream.position", positioned, f"updates={len(collector.positions)}")

    close = UnifiedOrder(
        instrument=instrument,
        order_type=OrderType.MARKET,
        side=OrderSide.SELL,
        quantity=quantity,
        time_in_force=TimeInForce.GTC,
        client_order_id=str(uuid.uuid4()),
        reduce_only=True,
    )
    try:
        await adapter.place_order(close)
    except Exception as exc:
        report.check("stream.close_place", False, _error(exc))
        return
    close_id = close.client_order_id or ""
    close_filled = await _wait_for(
        lambda: OrderStatus.FILLED in collector.order_statuses(close_id), timeout=20
    )
    report.check(
        "stream.close_filled",
        close_filled,
        f"statuses={_status_names(collector.order_statuses(close_id))}",
    )
    close_seen = await _wait_for(lambda: bool(collector.fill_ids(close_id)), timeout=20)
    close_fill_ids = collector.fill_ids(close_id)
    report.check(
        "stream.close_fill",
        close_seen,
        f"platform_fill_id={close_fill_ids[0] if close_fill_ids else None}",
    )

    balanced = await _wait_for(lambda: bool(collector.balances), timeout=20)
    report.check("stream.balance", balanced, f"updates={len(collector.balances)}")
    report.check("stream.still_connected", adapter.streams_connected, "supervisor running")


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
    if args.streams:
        bus = EventBus()
        collector = _StreamCollector(bus)
        adapter = CcxtAdapter(config, event_bus=bus, profile_registry=_candidate_registry())
    else:
        adapter = CcxtAdapter(config)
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
            await _stream_pass(adapter, instrument, args.quantity, resting, collector, report)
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

        quantity = args.quantity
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

        trigger = UnifiedOrder(
            instrument=instrument,
            order_type=OrderType.STOP,
            side=OrderSide.BUY,
            quantity=quantity,
            time_in_force=TimeInForce.GTC,
            client_order_id=str(uuid.uuid4()),
            stop_price=mid * Decimal("1.03"),
        )
        resting.append(trigger.client_order_id or "")
        await _place_and_cancel(adapter, trigger, "trigger", report)
        resting.remove(trigger.client_order_id or "")

        if args.market_order:
            await _fill_pass(adapter, instrument, quantity, report)
        else:
            report.skip("fill_pass", "pass --market-order to place a market order and join a fill")
            report.skip("trigger_fill_join", "a fired trigger depends on market movement")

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
        "--quantity", type=Decimal, default=Decimal("1"), help="order size in contracts; default 1"
    )
    parser.add_argument(
        "--execute", action="store_true", help="place and cancel orders; off is read only"
    )
    parser.add_argument(
        "--market-order",
        action="store_true",
        help="place a small market order and confirm a fill joins; implies --execute",
    )
    parser.add_argument(
        "--streams",
        action="store_true",
        help="validate private streams for a candidate profile; places and cancels orders",
    )
    args = parser.parse_args(argv)
    if args.market_order:
        args.execute = True
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
