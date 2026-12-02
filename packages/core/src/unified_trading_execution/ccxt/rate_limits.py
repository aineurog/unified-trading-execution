"""Rate limit observation for the CCXT adapter.

CCXT keeps its own weighted limiter per client. This tracker describes what the
adapter can honestly say about its own share of the venue budget, using three
provenance tiers:

- ``OBSERVED``: the venue reported remaining requests, a reset window, or a
  retry delay. Trust the reported numbers.
- ``ESTIMATED``: derived from CCXT's configured pacing. One request per pacing
  interval is the conservative reading.
- ``OPAQUE``: the client has no pacing information. The tracker still reports a
  single slot per second so unknown usage never looks unlimited.

CCXT's limiter only sees this client. Several clients on one account, or several
processes behind one IP, share venue limits the tracker cannot observe; keep
their combined rate below the certified budget.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from unified_trading_execution.adapter import RateLimits

_DEFAULT_INTERVAL_SECONDS = 1.0
_DEFAULT_COOLDOWN_SECONDS = 1.0
_EPOCH_SECONDS_THRESHOLD = 1_000_000_000
_EPOCH_MILLISECONDS_THRESHOLD = 1_000_000_000_000


class RateLimitProvenance(StrEnum):
    """Where the current rate limit reading came from."""

    OBSERVED = "observed"
    ESTIMATED = "estimated"
    OPAQUE = "opaque"


@dataclass(slots=True)
class _Observation:
    remaining: int | None = None
    limit: int | None = None
    reset_at: datetime | None = None
    provenance: RateLimitProvenance = RateLimitProvenance.ESTIMATED


class CcxtRateLimitTracker:
    """Track the adapter's own rated calls and cooldowns.

    ``rate_limit_ms`` is the client pacing interval CCXT reports. A value of
    zero or less means the client has no pacing information and reads become
    opaque.
    """

    def __init__(
        self,
        *,
        rate_limit_ms: float,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if rate_limit_ms < 0:
            raise ValueError("rate_limit_ms must not be negative")
        self._interval_seconds = (
            rate_limit_ms / 1000.0 if rate_limit_ms > 0 else _DEFAULT_INTERVAL_SECONDS
        )
        self._clock = clock or (lambda: datetime.now(tz=UTC))
        self._window_started_at = self._clock()
        self._window_cost = 0.0
        self._observation = _Observation(
            provenance=(
                RateLimitProvenance.ESTIMATED if rate_limit_ms > 0 else RateLimitProvenance.OPAQUE
            )
        )
        self._cooldown_until: datetime | None = None
        self._last_provenance = self._observation.provenance

    @property
    def provenance(self) -> RateLimitProvenance:
        """Provenance of the most recent reading."""
        return self._last_provenance

    @property
    def interval_seconds(self) -> float:
        """The pacing interval CCXT enforces for this client."""
        return self._interval_seconds

    def note_request(self, cost: float = 1.0) -> None:
        """Record a weighted call against the current pacing window."""
        if cost < 0:
            raise ValueError("cost must not be negative")
        now = self._clock()
        self._roll_window(now)
        self._window_cost += cost

    def note_headers(self, headers: Mapping[str, str]) -> None:
        """Read common venue rate limit headers, when present.

        Unrecognised or malformed headers are ignored; a header cannot make an
        opaque client look unlimited.
        """
        normalized = {str(key).strip().lower(): str(value) for key, value in headers.items()}
        now = self._clock()

        retry_after = _parse_float(normalized.get("retry-after"))
        if retry_after is not None and retry_after >= 0:
            self.note_rate_limit(retry_after_seconds=retry_after)
            return

        remaining = _parse_int(normalized.get("x-ratelimit-remaining"))
        if remaining is None:
            return
        limit = _parse_int(normalized.get("x-ratelimit-limit"))
        reset_at = _parse_reset(normalized.get("x-ratelimit-reset"), now)

        self._observation = _Observation(
            remaining=max(0, remaining),
            limit=limit if limit is not None and limit > 0 else None,
            reset_at=reset_at,
            provenance=RateLimitProvenance.OBSERVED,
        )
        self._last_provenance = RateLimitProvenance.OBSERVED

    def note_rate_limit(self, *, retry_after_seconds: float | None = None) -> None:
        """Record a venue rate limit rejection and start a cooldown."""
        now = self._clock()
        if retry_after_seconds is not None and retry_after_seconds >= 0:
            cooldown = retry_after_seconds
            provenance = RateLimitProvenance.OBSERVED
        else:
            cooldown = max(self._interval_seconds, _DEFAULT_COOLDOWN_SECONDS)
            provenance = RateLimitProvenance.ESTIMATED
        self._cooldown_until = now + timedelta(seconds=cooldown)
        self._observation = _Observation(
            remaining=0,
            reset_at=self._cooldown_until,
            provenance=provenance,
        )
        self._last_provenance = provenance

    def is_cooling_down(self) -> bool:
        """Whether a tracked cooldown is still active."""
        return self._cooldown_until is not None and self._clock() < self._cooldown_until

    def snapshot(self) -> RateLimits:
        """Collapse the tracked state into the UTE scalar rate limit record."""
        now = self._clock()
        if self._cooldown_until is not None and now < self._cooldown_until:
            return RateLimits(
                requests_per_interval=1,
                interval_seconds=self._interval_seconds,
                remaining=0,
                reset_at=self._cooldown_until,
            )

        observed = self._observation
        if (
            observed.provenance is RateLimitProvenance.OBSERVED
            and observed.reset_at is not None
            and observed.reset_at > now
            and observed.remaining is not None
        ):
            capacity = observed.limit if observed.limit is not None else 1
            return RateLimits(
                requests_per_interval=capacity,
                interval_seconds=self._interval_seconds,
                remaining=min(observed.remaining, capacity),
                reset_at=observed.reset_at,
            )

        self._roll_window(now)
        remaining = 0 if self._window_cost >= 1.0 else 1
        self._last_provenance = (
            RateLimitProvenance.ESTIMATED
            if observed.provenance is not RateLimitProvenance.OPAQUE
            else RateLimitProvenance.OPAQUE
        )
        return RateLimits(
            requests_per_interval=1,
            interval_seconds=self._interval_seconds,
            remaining=remaining,
            reset_at=self._window_started_at + timedelta(seconds=self._interval_seconds),
        )

    def _roll_window(self, now: datetime) -> None:
        elapsed = (now - self._window_started_at).total_seconds()
        if elapsed >= self._interval_seconds:
            self._window_started_at = now
            self._window_cost = 0.0


def _parse_float(value: str | None) -> float | None:
    if value is None:
        return None
    try:
        return float(value.strip())
    except ValueError:
        return None


def _parse_int(value: str | None) -> int | None:
    number = _parse_float(value)
    if number is None:
        return None
    return int(number)


def _parse_reset(value: str | None, now: datetime) -> datetime | None:
    number = _parse_float(value)
    if number is None:
        return None
    if number >= _EPOCH_MILLISECONDS_THRESHOLD:
        return datetime.fromtimestamp(number / 1000.0, tz=UTC)
    if number >= _EPOCH_SECONDS_THRESHOLD:
        return datetime.fromtimestamp(number, tz=UTC)
    return now + timedelta(seconds=number)
