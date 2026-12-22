"""Polling schedule under a daily credit budget. Pure logic: no network, no real clock.

Times are monotonic seconds supplied by the caller, so tests can drive it with a fake clock.
"""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from skystream_ingest.geo import BoundingBox

SAFETY_MARGIN = 1.05
BACKOFF_BASE_S = 5.0
BACKOFF_MAX_S = 300.0
AUTH_FAILURE_WAIT_S = 60.0


@dataclass
class Tier:
    """One polling tier: the whole world, or a focus area."""

    name: str
    interval_s: float
    cost: int
    bbox: BoundingBox | None
    next_due: float = 0.0


def seconds_until_reset(now_utc: datetime, reset_hour_utc: int) -> float:
    """Seconds until the next daily credit reset (assumed at reset_hour_utc o'clock UTC)."""
    now_utc = now_utc.astimezone(UTC)
    boundary = now_utc.replace(hour=reset_hour_utc, minute=0, second=0, microsecond=0)
    if boundary <= now_utc:
        boundary += timedelta(days=1)
    return (boundary - now_utc).total_seconds()


class BudgetScheduler:
    def __init__(self, tiers: Sequence[Tier], *, start: float = 0.0) -> None:
        self.tiers = list(tiers)
        for tier in self.tiers:
            tier.next_due = start
        self._blocked_until = 0.0
        self._failures = 0

    def next_tier(self) -> Tier:
        """The tier that is due first; on a tie, the one listed first (the world)."""
        return min(self.tiers, key=lambda tier: tier.next_due)

    def ready_at(self) -> float:
        """The monotonic time at which the next request may be sent."""
        return max(self._blocked_until, self.next_tier().next_due)

    def planned_spend(self, *, seconds_to_reset: float) -> float:
        """Credits the normal schedule would use before the next reset."""
        return sum(t.cost * seconds_to_reset / t.interval_s for t in self.tiers)

    def stretched_interval(
        self, tier: Tier, *, remaining: int | None, seconds_to_reset: float
    ) -> float:
        """The tier's interval, slowed down (all tiers equally) if credits are running low."""
        if remaining is None or remaining <= 0:
            return tier.interval_s
        planned = self.planned_spend(seconds_to_reset=seconds_to_reset)
        if remaining >= planned:
            return tier.interval_s
        return tier.interval_s * planned / remaining * SAFETY_MARGIN

    def on_success(
        self, tier: Tier, *, now: float, remaining: int | None, seconds_to_reset: float
    ) -> None:
        self._failures = 0
        interval = self.stretched_interval(
            tier, remaining=remaining, seconds_to_reset=seconds_to_reset
        )
        # Keep the original grid; if we fell behind, skip to the next future slot (no burst).
        slots = max(1, math.floor((now - tier.next_due) / interval) + 1)
        tier.next_due += slots * interval
        if remaining is not None and remaining < min(t.cost for t in self.tiers):
            self._blocked_until = max(self._blocked_until, now + seconds_to_reset)

    def on_rate_limited(self, *, now: float, retry_after_s: float) -> None:
        self._blocked_until = max(self._blocked_until, now + retry_after_s)

    def on_failure(self, *, now: float) -> None:
        """Network error or server error: wait 5 s, then 10, 20 ... at most 300 s."""
        self._failures += 1
        delay = min(BACKOFF_BASE_S * 2 ** (self._failures - 1), BACKOFF_MAX_S)
        self._blocked_until = max(self._blocked_until, now + delay)

    def on_auth_failure(self, *, now: float) -> None:
        self._blocked_until = max(self._blocked_until, now + AUTH_FAILURE_WAIT_S)
