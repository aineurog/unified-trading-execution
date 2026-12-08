"""Read only capability probe for a configured CCXT profile.

The probe answers "what can this account actually see right now?" without
placing, modifying, or cancelling anything and without touching a StateStore.
Each check reports the evidence it gathered: available, unavailable, not
applicable to the market family, or not tested because no safe read exists.
Missing evidence is never upgraded to support.

Errors are reported by exception type and a truncated message. Venue messages
can echo request parameters, so the message is collapsed to one line and capped
at 200 characters before it is copied into a report.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from unified_trading_execution.ccxt.market_data import candle_seconds
from unified_trading_execution.ccxt.profiles import (
    CcxtMarketType,
    CertificationStatus,
    ExchangeProfileKey,
)
from unified_trading_execution.errors import UteError
from unified_trading_execution.trailing.types import TrailingBasis
from unified_trading_execution.types.instrument import Instrument

if TYPE_CHECKING:
    from unified_trading_execution.ccxt.adapter import CcxtAdapter

CLIENT_ID_NAMESPACE = "ccxt-"


class ProbeStatus(StrEnum):
    """What one probe check could establish."""

    AVAILABLE = "available"
    UNAVAILABLE = "unavailable"
    NOT_APPLICABLE = "not_applicable"
    NOT_TESTED = "not_tested"


@dataclass(frozen=True, slots=True)
class ProbeCheck:
    """One read only observation with the evidence behind it."""

    name: str
    status: ProbeStatus
    detail: str


@dataclass(frozen=True, slots=True)
class CcxtProbeReport:
    """Deterministic result of one read only probe pass."""

    profile_key: ExchangeProfileKey
    certification_status: CertificationStatus
    checks: tuple[ProbeCheck, ...]

    def check(self, name: str) -> ProbeCheck | None:
        """Return the check named *name*, if the probe produced it."""
        return next((check for check in self.checks if check.name == name), None)

    def as_rows(self) -> tuple[Mapping[str, str], ...]:
        """Render the checks as deterministic name/status/detail rows."""
        return tuple(
            {
                "check": check.name,
                "status": check.status.value,
                "detail": check.detail,
            }
            for check in self.checks
        )


async def probe_ccxt(
    adapter: CcxtAdapter,
    *,
    instruments: Sequence[Instrument] = (),
) -> CcxtProbeReport:
    """Probe *adapter* with read only calls.

    The adapter must already be connected. Public reads are always allowed;
    private reads report whether the configured keys can see balances,
    positions, orders, and fills. Client order ID round trip is reported only
    when a read response echoes an identifier; the probe never places an order
    to manufacture that evidence.
    """
    if not adapter.is_connected:
        raise UteError("the read only probe requires a connected CCXT adapter")

    checks: list[ProbeCheck] = []
    for instrument in instruments:
        checks.append(await _instrument_check(adapter, instrument))
        checks.append(await _ticker_check(adapter, instrument))
        checks.append(await _candle_check(adapter, instrument))
    if not instruments:
        checks.append(
            ProbeCheck(
                name="market_data",
                status=ProbeStatus.NOT_TESTED,
                detail="no instruments supplied",
            )
        )

    checks.append(await _balances_check(adapter))
    checks.append(await _positions_check(adapter))
    open_orders, open_order_ids = await _open_orders_check(adapter)
    checks.append(open_orders)
    fills, fill_ids = await _fills_check(adapter)
    checks.append(fills)
    checks.append(_client_id_check(open_order_ids, fill_ids))

    return CcxtProbeReport(
        profile_key=adapter.profile.key,
        certification_status=adapter.profile.status,
        checks=tuple(checks),
    )


async def _instrument_check(adapter: CcxtAdapter, instrument: Instrument) -> ProbeCheck:
    name = f"instrument:{instrument.symbol}"
    try:
        await adapter.fetch_instrument_spec(instrument)
    except NotImplementedError:
        return ProbeCheck(name, ProbeStatus.NOT_APPLICABLE, "instrument metadata unsupported")
    except Exception as exc:
        return ProbeCheck(name, ProbeStatus.UNAVAILABLE, _failure_detail(exc))
    return ProbeCheck(name, ProbeStatus.AVAILABLE, "market resolved")


async def _ticker_check(adapter: CcxtAdapter, instrument: Instrument) -> ProbeCheck:
    name = f"ticker:{instrument.symbol}"
    try:
        ticker = await adapter.fetch_ticker(instrument)
    except NotImplementedError:
        return ProbeCheck(name, ProbeStatus.NOT_APPLICABLE, "ticker unsupported")
    except Exception as exc:
        return ProbeCheck(name, ProbeStatus.UNAVAILABLE, _failure_detail(exc))
    if ticker is None:
        return ProbeCheck(name, ProbeStatus.UNAVAILABLE, "no live quote")
    prices = {
        TrailingBasis.LAST: ticker.last,
        TrailingBasis.BID: ticker.bid,
        TrailingBasis.ASK: ticker.ask,
        TrailingBasis.MARK: ticker.mark,
        TrailingBasis.MID: ticker.mid,
    }
    bases = sorted(
        basis.value
        for basis in adapter.market_data_capability(instrument).ticker_bases
        if prices[basis] is not None
    )
    return ProbeCheck(name, ProbeStatus.AVAILABLE, f"prices: {','.join(bases) or 'none'}")


async def _candle_check(adapter: CcxtAdapter, instrument: Instrument) -> ProbeCheck:
    name = f"candles:{instrument.symbol}"
    try:
        timeframes = adapter.market_data_capability(instrument).candle_timeframes
    except Exception as exc:
        return ProbeCheck(name, ProbeStatus.UNAVAILABLE, _failure_detail(exc))
    if not timeframes:
        return ProbeCheck(name, ProbeStatus.NOT_APPLICABLE, "no supported timeframes")
    timeframe = min(timeframes, key=candle_seconds)
    try:
        candles = await adapter.fetch_candles(instrument, timeframe, limit=1)
    except NotImplementedError:
        return ProbeCheck(name, ProbeStatus.NOT_APPLICABLE, "candles unsupported")
    except Exception as exc:
        return ProbeCheck(name, ProbeStatus.UNAVAILABLE, _failure_detail(exc))
    if not candles:
        return ProbeCheck(name, ProbeStatus.UNAVAILABLE, f"no closed {timeframe.value} bar")
    return ProbeCheck(name, ProbeStatus.AVAILABLE, f"closed {timeframe.value} bar")


async def _balances_check(adapter: CcxtAdapter) -> ProbeCheck:
    try:
        balances = await adapter.fetch_balances()
    except NotImplementedError:
        return ProbeCheck("balances", ProbeStatus.NOT_APPLICABLE, "balances unsupported")
    except Exception as exc:
        return ProbeCheck("balances", ProbeStatus.UNAVAILABLE, _failure_detail(exc))
    return ProbeCheck("balances", ProbeStatus.AVAILABLE, f"{len(balances)} currencies visible")


async def _positions_check(adapter: CcxtAdapter) -> ProbeCheck:
    if adapter.profile.key.market_type is CcxtMarketType.SPOT:
        return ProbeCheck(
            "positions",
            ProbeStatus.NOT_APPLICABLE,
            "spot holdings reconcile as balances",
        )
    try:
        positions = await adapter.fetch_positions()
    except NotImplementedError:
        return ProbeCheck("positions", ProbeStatus.NOT_APPLICABLE, "positions unsupported")
    except Exception as exc:
        return ProbeCheck("positions", ProbeStatus.UNAVAILABLE, _failure_detail(exc))
    return ProbeCheck("positions", ProbeStatus.AVAILABLE, f"{len(positions)} open position legs")


async def _open_orders_check(adapter: CcxtAdapter) -> tuple[ProbeCheck, int]:
    try:
        orders = await adapter.fetch_open_orders()
    except NotImplementedError:
        return (
            ProbeCheck("open_orders", ProbeStatus.NOT_APPLICABLE, "open orders unsupported"),
            0,
        )
    except Exception as exc:
        return (
            ProbeCheck("open_orders", ProbeStatus.UNAVAILABLE, _failure_detail(exc)),
            0,
        )
    return (
        ProbeCheck("open_orders", ProbeStatus.AVAILABLE, f"{len(orders)} open orders visible"),
        _real_client_ids(orders),
    )


async def _fills_check(adapter: CcxtAdapter) -> tuple[ProbeCheck, int]:
    try:
        fills = await adapter.fetch_fills()
    except NotImplementedError:
        return ProbeCheck("fills", ProbeStatus.NOT_APPLICABLE, "fills unsupported"), 0
    except Exception as exc:
        return ProbeCheck("fills", ProbeStatus.UNAVAILABLE, _failure_detail(exc)), 0
    return (
        ProbeCheck("fills", ProbeStatus.AVAILABLE, f"{len(fills)} client IDs with fills"),
        _real_client_ids(fills),
    )


def _real_client_ids(records: Mapping[str, object]) -> int:
    return sum(1 for client_id in records if not client_id.startswith(CLIENT_ID_NAMESPACE))


def _client_id_check(open_order_ids: int, fill_ids: int) -> ProbeCheck:
    if open_order_ids or fill_ids:
        return ProbeCheck(
            "client_order_id",
            ProbeStatus.AVAILABLE,
            "client IDs echoed on readable records",
        )
    return ProbeCheck(
        "client_order_id",
        ProbeStatus.NOT_TESTED,
        "no read visible client IDs; probe never places orders",
    )


def _failure_detail(exc: Exception) -> str:
    detail = str(exc).strip().replace("\n", " ")
    if len(detail) > 200:
        detail = detail[:197] + "..."
    return f"failed: {type(exc).__name__}: {detail}" if detail else f"failed: {type(exc).__name__}"
