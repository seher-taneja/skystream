from datetime import UTC, datetime

import pytest

from skystream_ingest.geo import BoundingBox
from skystream_ingest.scheduler import BudgetScheduler, Tier, seconds_until_reset

FOCUS = BoundingBox(29.5, -99.5, 34.5, -94.5)
DAY = 86400.0


def make(start: float = 0.0) -> BudgetScheduler:
    tiers = [
        Tier("world", interval_s=150.0, cost=4, bbox=None),
        Tier("focus", interval_s=60.0, cost=1, bbox=FOCUS),
    ]
    return BudgetScheduler(tiers, start=start)


def run_day(scheduler: BudgetScheduler, seconds: float) -> dict[str, int]:
    """Simulate perfect polling for `seconds`; returns request counts per tier."""
    counts = {"world": 0, "focus": 0}
    now = 0.0
    while True:
        tier = scheduler.next_tier()
        now = max(now, scheduler.ready_at())
        if now >= seconds:
            return counts
        counts[tier.name] += 1
        scheduler.on_success(tier, now=now, remaining=None, seconds_to_reset=DAY - now)


def test_both_tiers_are_due_at_start_and_world_goes_first() -> None:
    scheduler = make()
    assert scheduler.next_tier().name == "world"
    assert scheduler.ready_at() == 0.0


def test_a_full_day_matches_the_design_credit_arithmetic() -> None:
    scheduler = make()
    counts = run_day(scheduler, DAY)
    assert counts == {"world": 576, "focus": 1440}
    assert counts["world"] * 4 + counts["focus"] * 1 == 3744


def test_planned_daily_spend_is_under_the_4000_credit_limit() -> None:
    assert make().planned_spend(seconds_to_reset=DAY) == pytest.approx(3744.0)


def test_interval_is_not_stretched_when_credits_are_plentiful() -> None:
    scheduler = make()
    tier = scheduler.tiers[1]
    assert scheduler.stretched_interval(tier, remaining=4000, seconds_to_reset=DAY) == 60.0
    assert scheduler.stretched_interval(tier, remaining=None, seconds_to_reset=DAY) == 60.0


def test_interval_stretches_when_the_budget_runs_low() -> None:
    scheduler = make()
    tier = scheduler.tiers[1]
    # Half a day left, 500 credits: planned spend is 1872, so slow down by 1872/500*1.05.
    stretched = scheduler.stretched_interval(tier, remaining=500, seconds_to_reset=43200.0)
    assert stretched == pytest.approx(60.0 * 1872 / 500 * 1.05)


def test_both_tiers_stretch_by_the_same_factor() -> None:
    scheduler = make()
    world, focus = scheduler.tiers
    a = scheduler.stretched_interval(world, remaining=500, seconds_to_reset=43200.0)
    b = scheduler.stretched_interval(focus, remaining=500, seconds_to_reset=43200.0)
    assert a / 150.0 == pytest.approx(b / 60.0)


def test_next_request_follows_the_stretched_interval() -> None:
    scheduler = make()
    focus = scheduler.tiers[1]
    scheduler.on_success(focus, now=0.0, remaining=500, seconds_to_reset=43200.0)
    assert focus.next_due == pytest.approx(60.0 * 1872 / 500 * 1.05)


def test_a_rate_limit_blocks_everything_for_exactly_the_retry_time() -> None:
    scheduler = make()
    scheduler.on_rate_limited(now=10.0, retry_after_s=120.0)
    assert scheduler.ready_at() == 130.0


def test_failures_back_off_5_10_20_and_stop_growing_at_300_seconds() -> None:
    scheduler = make()
    delays = []
    now = 0.0
    for _ in range(9):
        scheduler.on_failure(now=now)
        delays.append(scheduler.ready_at() - now)
        now = scheduler.ready_at()
    assert delays == [5, 10, 20, 40, 80, 160, 300, 300, 300]


def test_a_success_resets_the_backoff() -> None:
    scheduler = make()
    scheduler.on_failure(now=0.0)
    scheduler.on_failure(now=5.0)
    tier = scheduler.next_tier()
    scheduler.on_success(tier, now=15.0, remaining=None, seconds_to_reset=DAY)
    scheduler.on_failure(now=20.0)
    assert scheduler.ready_at() == 25.0


def test_auth_failure_waits_60_seconds() -> None:
    scheduler = make()
    scheduler.on_auth_failure(now=100.0)
    assert scheduler.ready_at() == 160.0


def test_missed_slots_are_skipped_not_replayed_in_a_burst() -> None:
    scheduler = make()
    focus = scheduler.tiers[1]
    focus.next_due = 100.0
    scheduler.on_success(focus, now=1000.0, remaining=None, seconds_to_reset=DAY)
    assert focus.next_due == 1060.0  # next slot on the original 60-second grid after now


def test_pause_until_the_reset_when_not_even_one_cheap_request_is_affordable() -> None:
    scheduler = make()
    tier = scheduler.next_tier()
    scheduler.on_success(tier, now=0.0, remaining=0, seconds_to_reset=7200.0)
    assert scheduler.ready_at() == 7200.0


def test_seconds_until_reset_counts_to_the_next_boundary() -> None:
    assert seconds_until_reset(datetime(2026, 12, 14, 23, 30, tzinfo=UTC), 0) == 1800.0
    assert seconds_until_reset(datetime(2026, 12, 14, 0, 0, tzinfo=UTC), 0) == DAY
    assert seconds_until_reset(datetime(2026, 12, 14, 5, 0, tzinfo=UTC), 6) == 3600.0
    assert seconds_until_reset(datetime(2026, 12, 14, 7, 0, tzinfo=UTC), 6) == 23 * 3600.0
