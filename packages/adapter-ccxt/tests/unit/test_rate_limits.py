"""Deterministic tests for the CCXT rate limit tracker."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from unified_trading_execution.adapter import RateLimits
from unified_trading_execution.ccxt.rate_limits import (
    CcxtRateLimitTracker,
    RateLimitProvenance,
)

START = datetime(2026, 12, 2, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    def __init__(self, now: datetime = START) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def tracker(clock: FakeClock) -> CcxtRateLimitTracker:
    return CcxtRateLimitTracker(rate_limit_ms=1000.0, clock=clock)


class TestEstimatedSnapshot:
    def test_initial_snapshot_offers_one_slot(self, tracker: CcxtRateLimitTracker) -> None:
        snapshot = tracker.snapshot()

        assert isinstance(snapshot, RateLimits)
        assert snapshot.requests_per_interval == 1
        assert snapshot.interval_seconds == 1.0
        assert snapshot.remaining == 1
        assert snapshot.reset_at == START + timedelta(seconds=1)
        assert snapshot.reset_at.tzinfo is UTC
        assert tracker.provenance is RateLimitProvenance.ESTIMATED

    def test_request_consumes_the_window(self, tracker: CcxtRateLimitTracker) -> None:
        tracker.note_request()

        snapshot = tracker.snapshot()
        assert snapshot.remaining == 0
        assert snapshot.reset_at == START + timedelta(seconds=1)

    def test_window_rolls_after_the_interval(
        self, tracker: CcxtRateLimitTracker, clock: FakeClock
    ) -> None:
        tracker.note_request()
        clock.advance(1.0)

        snapshot = tracker.snapshot()
        assert snapshot.remaining == 1
        assert snapshot.reset_at == clock.now + timedelta(seconds=1)

    def test_weighted_cost_consumes_the_slot(self, tracker: CcxtRateLimitTracker) -> None:
        tracker.note_request(cost=2.5)
        assert tracker.snapshot().remaining == 0

    def test_negative_cost_is_rejected(self, tracker: CcxtRateLimitTracker) -> None:
        with pytest.raises(ValueError, match="cost"):
            tracker.note_request(cost=-1)

    def test_negative_pacing_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="rate_limit_ms"):
            CcxtRateLimitTracker(rate_limit_ms=-1)


class TestObservedHeaders:
    def test_remaining_limit_and_epoch_reset_are_trusted(
        self, tracker: CcxtRateLimitTracker, clock: FakeClock
    ) -> None:
        reset = int((clock.now + timedelta(seconds=5)).timestamp())
        tracker.note_headers(
            {
                "X-RateLimit-Limit": "10",
                "X-RateLimit-Remaining": "7",
                "X-RateLimit-Reset": str(reset),
            }
        )

        snapshot = tracker.snapshot()
        assert snapshot.requests_per_interval == 10
        assert snapshot.remaining == 7
        assert snapshot.reset_at == clock.now + timedelta(seconds=5)
        assert tracker.provenance is RateLimitProvenance.OBSERVED

    def test_relative_reset_is_interpreted_as_seconds(
        self, tracker: CcxtRateLimitTracker, clock: FakeClock
    ) -> None:
        tracker.note_headers(
            {"x-ratelimit-limit": "5", "x-ratelimit-remaining": "3", "x-ratelimit-reset": "30"}
        )

        assert tracker.snapshot().reset_at == clock.now + timedelta(seconds=30)

    def test_millisecond_epoch_reset(self, tracker: CcxtRateLimitTracker, clock: FakeClock) -> None:
        reset_ms = int((clock.now + timedelta(seconds=2)).timestamp() * 1000)
        tracker.note_headers(
            {
                "x-ratelimit-limit": "5",
                "x-ratelimit-remaining": "4",
                "x-ratelimit-reset": str(reset_ms),
            }
        )

        assert tracker.snapshot().reset_at == clock.now + timedelta(seconds=2)

    def test_remaining_without_reset_stays_conservative(
        self, tracker: CcxtRateLimitTracker
    ) -> None:
        tracker.note_headers({"x-ratelimit-remaining": "7"})

        snapshot = tracker.snapshot()
        assert snapshot.requests_per_interval == 1
        assert snapshot.remaining == 1
        assert tracker.provenance is RateLimitProvenance.ESTIMATED

    def test_large_remaining_without_limit_is_not_unlimited(
        self, tracker: CcxtRateLimitTracker, clock: FakeClock
    ) -> None:
        reset = int((clock.now + timedelta(seconds=5)).timestamp())
        tracker.note_headers({"x-ratelimit-remaining": "999999", "x-ratelimit-reset": str(reset)})

        snapshot = tracker.snapshot()
        assert snapshot.requests_per_interval == 1
        assert snapshot.remaining == 1

    def test_unrecognised_headers_are_ignored(self, tracker: CcxtRateLimitTracker) -> None:
        tracker.note_headers({"x-something": "1"})
        assert tracker.provenance is RateLimitProvenance.ESTIMATED
        assert tracker.snapshot().remaining == 1

    def test_malformed_numbers_are_ignored(self, tracker: CcxtRateLimitTracker) -> None:
        tracker.note_headers({"x-ratelimit-remaining": "many", "retry-after": "soon"})
        assert tracker.provenance is RateLimitProvenance.ESTIMATED
        assert tracker.snapshot().remaining == 1


class TestCooldown:
    def test_retry_after_header_starts_observed_cooldown(
        self, tracker: CcxtRateLimitTracker, clock: FakeClock
    ) -> None:
        tracker.note_headers({"Retry-After": "3"})

        assert tracker.is_cooling_down()
        snapshot = tracker.snapshot()
        assert snapshot.remaining == 0
        assert snapshot.reset_at == clock.now + timedelta(seconds=3)
        assert tracker.provenance is RateLimitProvenance.OBSERVED

    def test_cooldown_expires(self, tracker: CcxtRateLimitTracker, clock: FakeClock) -> None:
        tracker.note_rate_limit(retry_after_seconds=3)
        clock.advance(3)

        assert not tracker.is_cooling_down()
        assert tracker.snapshot().remaining == 1
        assert tracker.provenance is RateLimitProvenance.ESTIMATED

    def test_cooldown_without_retry_after_uses_estimated_backoff(
        self, tracker: CcxtRateLimitTracker, clock: FakeClock
    ) -> None:
        tracker.note_rate_limit()

        assert tracker.is_cooling_down()
        snapshot = tracker.snapshot()
        assert snapshot.remaining == 0
        assert snapshot.reset_at == clock.now + timedelta(seconds=1)
        assert tracker.provenance is RateLimitProvenance.ESTIMATED

    def test_cooldown_blocks_even_after_a_new_window(
        self, tracker: CcxtRateLimitTracker, clock: FakeClock
    ) -> None:
        tracker.note_rate_limit(retry_after_seconds=10)
        clock.advance(2)

        assert tracker.snapshot().remaining == 0


class TestOpaqueClients:
    def test_opaque_client_is_labelled_and_bounded(self) -> None:
        tracker = CcxtRateLimitTracker(rate_limit_ms=0, clock=FakeClock())

        snapshot = tracker.snapshot()
        assert snapshot.requests_per_interval == 1
        assert snapshot.remaining == 1
        assert tracker.provenance is RateLimitProvenance.OPAQUE

    def test_opaque_client_consumes_its_single_slot(self) -> None:
        tracker = CcxtRateLimitTracker(rate_limit_ms=0, clock=FakeClock())
        tracker.note_request()

        assert tracker.snapshot().remaining == 0
        assert tracker.provenance is RateLimitProvenance.OPAQUE


class TestConcurrency:
    async def test_concurrent_requests_accumulate(self, tracker: CcxtRateLimitTracker) -> None:
        async def note() -> None:
            tracker.note_request()

        await asyncio.gather(*(note() for _ in range(5)))

        assert tracker.snapshot().remaining == 0
