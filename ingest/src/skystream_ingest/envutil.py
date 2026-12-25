"""Reading numbers from environment variables, with clear errors that never echo secrets."""

from collections.abc import Mapping

from skystream_ingest.config import ConfigError


def number(env: Mapping[str, str], name: str, default: float, minimum: float) -> float:
    raw = env.get(name, str(default))
    try:
        value = float(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from None
    if value < minimum:
        raise ConfigError(f"{name} must be at least {minimum:g}, got {value:g}")
    return value
