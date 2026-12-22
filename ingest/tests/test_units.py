import pytest

from skystream_ingest import units


def test_metres_to_feet_known_value() -> None:
    assert units.m_to_ft(1000.0) == pytest.approx(3280.84, abs=0.005)


def test_feet_to_metres_is_exact_definition() -> None:
    assert units.ft_to_m(1.0) == pytest.approx(0.3048, abs=1e-12)


def test_metres_per_second_to_knots_known_value() -> None:
    # 1 knot is exactly 1852/3600 m/s, so 100 m/s is 194.384... knots.
    assert units.ms_to_kt(100.0) == pytest.approx(194.384, abs=0.001)


def test_metres_per_second_to_feet_per_minute_known_value() -> None:
    assert units.ms_to_fpm(10.0) == pytest.approx(1968.504, abs=0.001)


def test_zero_stays_zero() -> None:
    assert units.m_to_ft(0.0) == 0.0
    assert units.ms_to_kt(0.0) == 0.0
    assert units.ms_to_fpm(0.0) == 0.0


def test_negative_vertical_rate_keeps_its_sign() -> None:
    assert units.ms_to_fpm(-5.0) == pytest.approx(-984.252, abs=0.001)


def test_event_helpers_round_once_to_the_event_types() -> None:
    assert units.alt_m_to_ft(1000.0) == 3281
    assert units.speed_ms_to_kt(86.6) == 168.3
    assert units.vrate_ms_to_fpm(-3.81) == -750


def test_event_helpers_pass_missing_values_through() -> None:
    assert units.alt_m_to_ft(None) is None
    assert units.speed_ms_to_kt(None) is None
    assert units.vrate_ms_to_fpm(None) is None
