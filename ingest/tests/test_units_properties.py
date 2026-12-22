"""Property-based tests: Hypothesis generates many inputs, we state what must always hold."""

from hypothesis import given
from hypothesis import strategies as st

from skystream_ingest import units

# Realistic range, finite numbers only (no NaN or infinity).
metres = st.floats(min_value=-1e6, max_value=1e6, allow_nan=False, allow_infinity=False)
speeds = st.floats(min_value=-1e4, max_value=1e4, allow_nan=False, allow_infinity=False)


@given(metres)
def test_metres_feet_round_trip(m: float) -> None:
    assert abs(units.ft_to_m(units.m_to_ft(m)) - m) <= 1e-9 * max(1.0, abs(m))


@given(speeds)
def test_speed_knots_round_trip(v: float) -> None:
    assert abs(units.kt_to_ms(units.ms_to_kt(v)) - v) <= 1e-9 * max(1.0, abs(v))


@given(speeds)
def test_vertical_rate_round_trip(v: float) -> None:
    assert abs(units.fpm_to_ms(units.ms_to_fpm(v)) - v) <= 1e-9 * max(1.0, abs(v))


@given(metres)
def test_rounded_altitude_is_within_half_a_foot(m: float) -> None:
    rounded = units.alt_m_to_ft(m)
    assert rounded is not None
    assert abs(rounded - units.m_to_ft(m)) <= 0.5


@given(metres)
def test_rounded_altitude_converts_back_within_rounding(m: float) -> None:
    rounded = units.alt_m_to_ft(m)
    assert rounded is not None
    # Half a foot is 0.1524 m; allow a tiny float margin.
    assert abs(units.ft_to_m(float(rounded)) - m) <= 0.1524 + 1e-6


@given(speeds)
def test_rounded_speed_is_within_rounding(v: float) -> None:
    rounded = units.speed_ms_to_kt(v)
    assert rounded is not None
    assert abs(rounded - units.ms_to_kt(v)) <= 0.05 + 1e-9


@given(speeds)
def test_rounded_vertical_rate_is_within_half_a_unit(v: float) -> None:
    rounded = units.vrate_ms_to_fpm(v)
    assert rounded is not None
    assert abs(rounded - units.ms_to_fpm(v)) <= 0.5


@given(metres, metres)
def test_conversion_keeps_order(a: float, b: float) -> None:
    if a <= b:
        assert units.m_to_ft(a) <= units.m_to_ft(b)
