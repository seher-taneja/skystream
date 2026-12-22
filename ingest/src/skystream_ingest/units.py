"""Unit conversion, done once at the edge (the collector).

OpenSky sends metres and metres per second. SkyStream events use aviation units (feet, knots,
feet per minute) because every threshold and display in aviation uses them. The factors are
exact by definition: 1 ft = 0.3048 m and 1 kt = 1852 m per 3600 s.

The plain functions return exact floats. The *_to_* event helpers at the bottom round once, to
the types the event schema uses, and pass missing values (None) through.
"""

METRES_PER_FOOT = 0.3048
METRES_PER_NAUTICAL_MILE = 1852.0
SECONDS_PER_HOUR = 3600.0
SECONDS_PER_MINUTE = 60.0


def m_to_ft(metres: float) -> float:
    return metres / METRES_PER_FOOT


def ft_to_m(feet: float) -> float:
    return feet * METRES_PER_FOOT


def ms_to_kt(metres_per_second: float) -> float:
    return metres_per_second * SECONDS_PER_HOUR / METRES_PER_NAUTICAL_MILE


def kt_to_ms(knots: float) -> float:
    return knots * METRES_PER_NAUTICAL_MILE / SECONDS_PER_HOUR


def ms_to_fpm(metres_per_second: float) -> float:
    return metres_per_second * SECONDS_PER_MINUTE / METRES_PER_FOOT


def fpm_to_ms(feet_per_minute: float) -> float:
    return feet_per_minute * METRES_PER_FOOT / SECONDS_PER_MINUTE


def alt_m_to_ft(metres: float | None) -> int | None:
    """Altitude for alt_baro_ft / alt_geo_ft: whole feet."""
    return None if metres is None else round(m_to_ft(metres))


def speed_ms_to_kt(metres_per_second: float | None) -> float | None:
    """Ground speed for gs_kt: knots, one decimal."""
    return None if metres_per_second is None else round(ms_to_kt(metres_per_second), 1)


def vrate_ms_to_fpm(metres_per_second: float | None) -> int | None:
    """Vertical rate for vrate_fpm: whole feet per minute."""
    return None if metres_per_second is None else round(ms_to_fpm(metres_per_second))
