"""RFC 3339 UTC timestamps: the only time format used in SkyStream events."""

from datetime import UTC, datetime


def parse_utc(text: str) -> datetime:
    """Parse "2026-12-14T18:03:05.412Z" into an aware UTC datetime.

    Raises ValueError for text that is not UTC (no trailing Z) or not a real date and time
    (for example 30 February).
    """
    if not text.endswith("Z"):
        raise ValueError(f"timestamp must end in Z (UTC): {text!r}")
    return datetime.fromisoformat(text).astimezone(UTC)


def format_utc(value: datetime) -> str:
    """Format an aware datetime as UTC text, with a fraction only when there is one."""
    if value.tzinfo is None:
        raise ValueError("datetime must have a timezone")
    utc = value.astimezone(UTC)
    text = utc.strftime("%Y-%m-%dT%H:%M:%S")
    fraction = f"{utc.microsecond:06d}".rstrip("0")
    return f"{text}.{fraction}Z" if fraction else f"{text}Z"
