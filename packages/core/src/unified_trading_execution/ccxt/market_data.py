"""Translate CCXT tickers and OHLCV rows into core market data types.

Core owns every ATR decision: warmup, staleness, and gap policy. This module
only converts vendor values faithfully. Prices cross the boundary through the
string based ``Decimal`` path. A candle whose computed close time is in the
future is still forming and is never returned; a malformed row is logged and
skipped rather than aborting the page, and a transport failure always raises
instead of looking like an empty history.

The forming candle is dropped by comparing the computed close time with the
caller's clock, so a venue that does not identify the open bar still cannot leak
it into ATR warmup.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation

from unified_trading_execution.ccxt.numeric import as_decimal
from unified_trading_execution.errors import PlatformError
from unified_trading_execution.trailing.types import CandleTimeframe
from unified_trading_execution.types.market_data import Candle, Ticker

logger = logging.getLogger(__name__)

_CANDLE_SECONDS = {
    CandleTimeframe.M1: 60,
    CandleTimeframe.M5: 300,
    CandleTimeframe.M15: 900,
    CandleTimeframe.M30: 1800,
    CandleTimeframe.H1: 3600,
    CandleTimeframe.H4: 14_400,
    CandleTimeframe.H8: 28_800,
    CandleTimeframe.H12: 43_200,
    CandleTimeframe.D1: 86_400,
}


def candle_seconds(timeframe: CandleTimeframe) -> int:
    """Return the duration of one bar for a core timeframe."""
    return _CANDLE_SECONDS[timeframe]


def supported_timeframes(timeframes: object) -> frozenset[CandleTimeframe]:
    """Return the core timeframes a CCXT client advertises.

    CCXT publishes the venue's supported timeframe strings on the client after
    markets load. A profile serves only the intersection with the core set; an
    unknown or absent map serves nothing.
    """
    if not isinstance(timeframes, Mapping):
        return frozenset()
    return frozenset(timeframe for timeframe in CandleTimeframe if timeframe.value in timeframes)


def parse_ticker(response: object, *, derivative: bool) -> Ticker | None:
    """Build a :class:`Ticker` from a CCXT unified ticker response.

    The unified ticker field is ``markPrice``; the older ``mark`` spelling is
    read as a fallback. The mark is only read for derivatives, because a spot
    venue never populates it even when the vendor response carries the field.
    Returns ``None`` when the venue has no live quote (every price is absent or
    zero), which is distinct from a malformed response, which raises.
    """
    if response is None:
        return None
    if not isinstance(response, Mapping):
        raise PlatformError(f"CCXT ticker is not a mapping: {response!r}")

    bid = _optional_price(response.get("bid"), "bid")
    ask = _optional_price(response.get("ask"), "ask")
    last = _optional_price(response.get("last"), "last")
    mark = None
    if derivative:
        mark_value = response.get("markPrice")
        if mark_value is None:
            mark_value = response.get("mark")
        mark = _optional_price(mark_value, "markPrice")
    if bid is None and ask is None and last is None and mark is None:
        return None
    return Ticker(bid=bid, ask=ask, last=last, mark=mark)


def ohlcv_key(row: object) -> object:
    """Return a stable dedupe key for an OHLCV row.

    The open timestamp is the identity. A row whose timestamp cannot be read
    falls back to its representation so paging still detects progress.
    """
    if isinstance(row, (list, tuple)) and row:
        value = row[0]
        if not isinstance(value, bool) and isinstance(value, (int, float, str)):
            try:
                return int(value)
            except (TypeError, ValueError):
                return repr(row)
    return repr(row)


def earliest_ohlcv_ms(rows: Iterable[object]) -> int | None:
    """Return the earliest readable open timestamp among *rows*."""
    earliest: int | None = None
    for row in rows:
        key = ohlcv_key(row)
        if isinstance(key, int) and (earliest is None or key < earliest):
            earliest = key
    return earliest


def parse_ohlcv(
    rows: object,
    *,
    timeframe: CandleTimeframe,
    now: datetime,
) -> list[Candle]:
    """Translate a CCXT OHLCV page into closed candles, oldest first.

    Rows are ``[timestamp_ms, open, high, low, close, volume]``. Duplicate open
    times are collapsed, the result is sorted ascending regardless of the
    vendor's ordering, and any bar whose close time has not passed is dropped.
    Gaps are preserved as gaps: this function never fabricates a bar.
    """
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware (UTC)")
    if not isinstance(rows, (list, tuple)):
        raise PlatformError(f"CCXT OHLCV response is not a list: {rows!r}")

    by_open: dict[datetime, Candle] = {}
    for row in rows:
        candle = _parse_row(row, timeframe=timeframe, now=now)
        if candle is not None:
            by_open[candle.open_time] = candle
    return [by_open[open_time] for open_time in sorted(by_open)]


def _parse_row(
    row: object,
    *,
    timeframe: CandleTimeframe,
    now: datetime,
) -> Candle | None:
    try:
        if not isinstance(row, (list, tuple)) or len(row) < 5:
            raise ValueError("OHLCV row is not an array of at least 5 fields")
        open_time = _timestamp_ms(row[0])
        close_time = open_time + timedelta(seconds=candle_seconds(timeframe))
        if close_time > now:
            return None
        return Candle(
            open_time=open_time,
            close_time=close_time,
            open=_decimal(row[1], "open"),
            high=_decimal(row[2], "high"),
            low=_decimal(row[3], "low"),
            close=_decimal(row[4], "close"),
        )
    except (IndexError, TypeError, ValueError, OverflowError, OSError, InvalidOperation):
        logger.warning("Skipping malformed CCXT OHLCV row: %r", row)
        return None


def _optional_price(value: object, field: str) -> Decimal | None:
    if value is None or value == "":
        return None
    parsed = _decimal(value, field)
    if parsed < 0:
        raise PlatformError(f"CCXT ticker has a negative {field}: {parsed}")
    return parsed if parsed > 0 else None


def _decimal(value: object, field: str) -> Decimal:
    try:
        parsed = as_decimal(value, field=field)
    except ValueError as exc:
        raise PlatformError(f"CCXT market data has invalid {field}: {value!r}") from exc
    if not parsed.is_finite():
        raise PlatformError(f"CCXT market data has invalid {field}: {value!r}")
    return parsed


def _timestamp_ms(value: object) -> datetime:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ValueError(f"invalid timestamp {value!r}")
    milliseconds = int(value)
    if milliseconds <= 0:
        raise ValueError(f"invalid timestamp {value!r}")
    return datetime.fromtimestamp(milliseconds / 1000, tz=UTC)
