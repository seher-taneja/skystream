"""Collector settings, read from environment variables (locally from the git-ignored .env)."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Self

from skystream_ingest.geo import BoundingBox

# DFW, Houston, Austin and San Antonio airports in one 5 x 5 degree box (1 credit per call).
DEFAULT_FOCUS = BoundingBox(lamin=29.5, lomin=-99.5, lamax=34.5, lomax=-94.5)


class ConfigError(ValueError):
    """Bad or missing settings. Messages name variables, never their values."""


def _number(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number") from None


@dataclass(frozen=True)
class OpenSkyConfig:
    client_id: str
    client_secret: str = field(repr=False)
    focus: BoundingBox = DEFAULT_FOCUS
    world_interval_s: float = 150.0
    focus_interval_s: float = 60.0
    credit_reset_utc_hour: int = 0

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> Self:
        missing = [n for n in ("OPENSKY_CLIENT_ID", "OPENSKY_CLIENT_SECRET") if not env.get(n)]
        if missing:
            raise ConfigError("missing required settings: " + ", ".join(missing))

        lamin = _number(env, "OPENSKY_FOCUS_LAMIN", DEFAULT_FOCUS.lamin)
        lomin = _number(env, "OPENSKY_FOCUS_LOMIN", DEFAULT_FOCUS.lomin)
        lamax = _number(env, "OPENSKY_FOCUS_LAMAX", DEFAULT_FOCUS.lamax)
        lomax = _number(env, "OPENSKY_FOCUS_LOMAX", DEFAULT_FOCUS.lomax)
        try:
            focus = BoundingBox(lamin=lamin, lomin=lomin, lamax=lamax, lomax=lomax)
        except ValueError as error:
            raise ConfigError(f"OPENSKY_FOCUS_* box is invalid: {error}") from None

        world_interval = _number(env, "OPENSKY_WORLD_INTERVAL_S", 150.0)
        focus_interval = _number(env, "OPENSKY_FOCUS_INTERVAL_S", 60.0)
        for name, value in (
            ("OPENSKY_WORLD_INTERVAL_S", world_interval),
            ("OPENSKY_FOCUS_INTERVAL_S", focus_interval),
        ):
            if value <= 0:
                raise ConfigError(f"{name} must be greater than 0")

        hour = _number(env, "OPENSKY_CREDIT_RESET_UTC_HOUR", 0)
        if hour != int(hour) or not 0 <= hour <= 23:
            raise ConfigError("OPENSKY_CREDIT_RESET_UTC_HOUR must be a whole number 0 to 23")

        return cls(
            client_id=env["OPENSKY_CLIENT_ID"],
            client_secret=env["OPENSKY_CLIENT_SECRET"],
            focus=focus,
            world_interval_s=world_interval,
            focus_interval_s=focus_interval,
            credit_reset_utc_hour=int(hour),
        )
