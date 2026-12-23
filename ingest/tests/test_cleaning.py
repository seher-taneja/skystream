from collections import defaultdict

import pytest
from hypothesis import given
from hypothesis import strategies as st

from skystream_ingest.cleaning import Cleaner
from skystream_ingest.geo import haversine_nm
from tests.fakes import NM_PER_DEGREE_LAT, make_event


def test_haversine_known_distances() -> None:
    assert haversine_nm(0, 0, 0, 0) == 0.0
    assert haversine_nm(0, 0, 1, 0) == pytest.approx(NM_PER_DEGREE_LAT, abs=0.001)
    assert haversine_nm(10, 20, 30, 40) == pytest.approx(haversine_nm(30, 40, 10, 20))
    # Austin to Dallas is roughly 160 nautical miles.
    assert 150 < haversine_nm(30.19, -97.67, 32.90, -97.04) < 175


def test_the_first_report_of_an_aircraft_is_kept() -> None:
    result = Cleaner().clean([make_event(t=0)])
    assert len(result.events) == 1
    assert result.dropped == {}


def test_a_duplicate_and_an_older_report_are_dropped_as_stale() -> None:
    cleaner = Cleaner()
    cleaner.clean([make_event(t=10)])
    result = cleaner.clean([make_event(t=10), make_event(t=5), make_event(t=15)])
    assert [e.t_position.second for e in result.events] == [15]
    assert result.dropped == {"stale_or_duplicate": 2}


def test_each_aircraft_is_tracked_separately() -> None:
    result = Cleaner().clean([make_event("aaaaaa", t=10), make_event("bbbbbb", t=5)])
    assert len(result.events) == 2


def test_with_two_sources_the_report_with_the_newer_position_time_wins() -> None:
    cleaner = Cleaner()
    first = cleaner.clean([make_event(t=10, source="opensky")])
    newer = cleaner.clean([make_event(t=12, source="receiver")])
    older = cleaner.clean([make_event(t=11, source="opensky")])
    assert (len(first.events), len(newer.events), len(older.events)) == (1, 1, 0)


def moved(north_nm: float, seconds: float) -> list[object]:
    return [make_event(t=0), make_event(t=seconds, lat=30.0 + north_nm / NM_PER_DEGREE_LAT)]


def test_plausible_movement_is_kept() -> None:
    first, second = moved(north_nm=5, seconds=60)  # 300 kt
    cleaner = Cleaner()
    cleaner.clean([first])  # type: ignore[list-item]
    assert len(cleaner.clean([second]).events) == 1  # type: ignore[list-item]


def test_an_impossible_jump_is_dropped() -> None:
    first, second = moved(north_nm=100, seconds=60)  # 6,000 kt
    cleaner = Cleaner()
    cleaner.clean([first])  # type: ignore[list-item]
    result = cleaner.clean([second])  # type: ignore[list-item]
    assert result.events == []
    assert result.dropped == {"position_jump": 1}


def test_the_limit_is_1000_knots_and_exactly_1000_is_allowed() -> None:
    first, ok = moved(north_nm=1000 / 60, seconds=60)  # 1,000 kt
    _, too_fast = moved(north_nm=1001 / 60, seconds=60)
    cleaner = Cleaner()
    cleaner.clean([first])  # type: ignore[list-item]
    assert cleaner.clean([too_fast]).dropped == {"position_jump": 1}  # type: ignore[list-item]
    assert len(cleaner.clean([ok]).events) == 1  # type: ignore[list-item]


def test_tiny_time_gaps_use_a_one_second_floor_so_noise_is_not_a_jump() -> None:
    # 0.2 nm in 0.5 s would be 1,440 kt; with a 1 s floor it is 720 kt and is kept.
    cleaner = Cleaner()
    cleaner.clean([make_event(t=0)])
    result = cleaner.clean([make_event(t=0.5, lat=30.0 + 0.2 / NM_PER_DEGREE_LAT)])
    assert len(result.events) == 1


def test_a_dropped_jump_does_not_become_the_new_baseline() -> None:
    cleaner = Cleaner()
    cleaner.clean([make_event(t=0)])
    cleaner.clean([make_event(t=60, lat=40.0)])  # bogus jump, dropped
    normal = cleaner.clean([make_event(t=120, lat=30.0 + 5 / NM_PER_DEGREE_LAT)])
    assert len(normal.events) == 1


def test_three_jumps_in_a_row_reset_the_baseline() -> None:
    cleaner = Cleaner()
    cleaner.clean([make_event(t=0, lat=10.0)])  # a bogus first report
    results = [cleaner.clean([make_event(t=60 * i, lat=30.0)]) for i in (1, 2, 3)]
    assert [len(r.events) for r in results] == [0, 0, 1]
    follow_up = cleaner.clean([make_event(t=240, lat=30.0 + 5 / NM_PER_DEGREE_LAT)])
    assert len(follow_up.events) == 1


def test_a_normal_report_resets_the_jump_count() -> None:
    cleaner = Cleaner()
    cleaner.clean([make_event(t=0)])
    cleaner.clean([make_event(t=60, lat=40.0)])  # jump 1
    cleaner.clean([make_event(t=120, lat=30.0 + 5 / NM_PER_DEGREE_LAT)])  # normal
    assert cleaner.clean([make_event(t=180, lat=40.0)]).dropped == {"position_jump": 1}
    assert cleaner.clean([make_event(t=240, lat=40.0)]).dropped == {"position_jump": 1}  # 2nd


def test_aircraft_not_seen_for_30_minutes_are_forgotten() -> None:
    cleaner = Cleaner()
    cleaner.clean([make_event("aaaaaa", t=0), make_event("bbbbbb", t=0)])
    assert cleaner.tracked == 2
    cleaner.clean([make_event("bbbbbb", t=31 * 60)])
    assert cleaner.tracked == 1  # aaaaaa was evicted
    assert len(cleaner.clean([make_event("aaaaaa", t=5)]).events) == 1


@given(
    st.lists(
        st.tuples(
            st.integers(min_value=0, max_value=3),  # which aircraft
            st.integers(min_value=0, max_value=600),  # seconds
            st.floats(min_value=29.0, max_value=31.0),  # lat
        ),
        max_size=60,
    )
)
def test_accepted_reports_of_one_aircraft_always_move_forward_in_time(
    reports: list[tuple[int, int, float]],
) -> None:
    cleaner = Cleaner()
    accepted: dict[str, list[float]] = defaultdict(list)
    for aircraft, seconds, lat in reports:
        icao = f"{aircraft:06x}"
        for event in cleaner.clean([make_event(icao, t=seconds, lat=lat)]).events:
            accepted[event.icao24].append(event.t_position.timestamp())
    for times in accepted.values():
        assert times == sorted(set(times))
