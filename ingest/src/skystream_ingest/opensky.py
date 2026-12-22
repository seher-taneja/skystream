"""OpenSky Network source adapter: OAuth2 token, /states/all requests, row conversion.

Official reference: https://openskynetwork.github.io/opensky-api/rest.html
"""

import logging
from collections import Counter
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from skystream_ingest import units
from skystream_ingest.clock import Clock
from skystream_ingest.config import OpenSkyConfig
from skystream_ingest.events import ContractError, PositionEvent
from skystream_ingest.geo import WORLD_CREDIT_COST, BoundingBox
from skystream_ingest.http import HttpClient, HttpResponse, TransportError
from skystream_ingest.scheduler import BudgetScheduler, Tier, seconds_until_reset
from skystream_ingest.sources import Batch
from skystream_ingest.timestamps import format_utc

log = logging.getLogger(__name__)

TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
)
STATES_URL = "https://opensky-network.org/api/states/all"

TOKEN_REFRESH_MARGIN_S = 60.0  # refresh this long before the 30-minute expiry
DEFAULT_TOKEN_LIFETIME_S = 1800.0
DEFAULT_RETRY_AFTER_S = 60.0
MIN_ROW_LENGTH = 17  # indices 0..16; index 17 (category) only appears with extended=1

# position_source codes from the OpenSky docs.
POSITION_SOURCES = {0: "adsb", 1: "asterix", 2: "mlat", 3: "flarm"}


class OpenSkyError(Exception):
    """Something went wrong talking to OpenSky. Messages never contain secrets."""


class OpenSkyAuthError(OpenSkyError):
    """OpenSky rejected our credentials or a freshly issued token."""


class OpenSkyTransientError(OpenSkyError):
    """Network trouble, a server error or an unreadable reply: worth retrying later."""


class OpenSkyRateLimited(OpenSkyError):
    def __init__(self, retry_after_s: float) -> None:
        self.retry_after_s = retry_after_s
        super().__init__(f"rate limited; retry after {retry_after_s:g} s")


# ---------------------------------------------------------------- row conversion


class _Drop(Exception):
    """A row that cannot become an event; the message is the drop reason."""


def _number(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise _Drop("malformed_row")
    return float(value)


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise _Drop("malformed_row")
    return value


def _event_from_row(row: object, t_received: datetime) -> PositionEvent:
    if not isinstance(row, list) or len(row) < MIN_ROW_LENGTH:
        raise _Drop("malformed_row")
    icao24 = _text(row[0])
    callsign = _text(row[1])
    time_position = _number(row[3])
    lon = _number(row[5])
    lat = _number(row[6])
    on_ground = row[8]
    if icao24 is None or not isinstance(on_ground, bool):
        raise _Drop("malformed_row")
    baro_m, speed_ms, track, vrate_ms, geo_m = (_number(row[i]) for i in (7, 9, 10, 11, 13))
    squawk = _text(row[14])
    source_code = _number(row[16])
    if time_position is None or lat is None or lon is None:
        raise _Drop("no_position")
    try:
        t_position = format_utc(datetime.fromtimestamp(time_position, UTC))
    except ValueError, OverflowError, OSError:
        raise _Drop("malformed_row") from None

    position_source = None if source_code is None else POSITION_SOURCES.get(int(source_code))
    data = {
        "schema_version": 1,
        "icao24": icao24.strip().lower(),
        "callsign": (callsign or "").strip().upper() or None,
        "source": "opensky",
        "position_source": position_source,
        "lat": lat,
        "lon": lon,
        "alt_baro_ft": units.alt_m_to_ft(baro_m),
        "alt_geo_ft": units.alt_m_to_ft(geo_m),
        "gs_kt": units.speed_ms_to_kt(speed_ms),
        "track_deg": None if track is None else round(track, 1) % 360.0,
        "vrate_fpm": units.vrate_ms_to_fpm(vrate_ms),
        "on_ground": on_ground,
        "squawk": squawk,
        "t_position": t_position,
        "t_received": format_utc(t_received),
    }
    try:
        return PositionEvent.from_dict(data)
    except ContractError as error:
        raise _Drop(f"invalid_{error.violations[0].field}") from None


@dataclass(frozen=True)
class ParseResult:
    events: list[PositionEvent]
    dropped: Counter[str]


def parse_states(body: Any, t_received: datetime) -> ParseResult:
    """Convert an OpenSky /states/all reply into events; count every dropped row by reason."""
    rows = body.get("states") if isinstance(body, dict) else None
    events: list[PositionEvent] = []
    dropped: Counter[str] = Counter()
    for row in rows or []:
        try:
            events.append(_event_from_row(row, t_received))
        except _Drop as drop:
            dropped[str(drop)] += 1
    return ParseResult(events, dropped)


# ---------------------------------------------------------------- HTTP client


class TokenProvider:
    """Gets an OAuth2 client-credentials token and keeps it until shortly before it expires."""

    def __init__(self, http: HttpClient, config: OpenSkyConfig, clock: Clock) -> None:
        self._http = http
        self._config = config
        self._clock = clock
        self._token: str | None = None
        self._expires_at = 0.0

    def invalidate(self) -> None:
        self._token = None

    async def get(self) -> str:
        now = self._clock.monotonic()
        if self._token is not None and now < self._expires_at - TOKEN_REFRESH_MARGIN_S:
            return self._token
        try:
            response = await self._http.request(
                "POST",
                TOKEN_URL,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._config.client_id,
                    "client_secret": self._config.client_secret,
                },
            )
        except TransportError as error:
            raise OpenSkyTransientError(f"token request failed: {error}") from None
        if response.status in (400, 401, 403):
            raise OpenSkyAuthError(f"OpenSky rejected the credentials (HTTP {response.status})")
        body = response.body
        if response.status != 200 or not isinstance(body, dict) or "access_token" not in body:
            raise OpenSkyTransientError(f"unexpected token reply (HTTP {response.status})")
        self._token = str(body["access_token"])
        lifetime = body.get("expires_in", DEFAULT_TOKEN_LIFETIME_S)
        self._expires_at = now + float(lifetime)
        return self._token


@dataclass(frozen=True)
class FetchResult:
    events: list[PositionEvent]
    dropped: Counter[str] = field(default_factory=Counter)
    remaining: int | None = None


def _int_header(response: HttpResponse, name: str) -> int | None:
    try:
        return int(response.headers[name])
    except KeyError, ValueError:
        return None


class OpenSkyClient:
    def __init__(self, http: HttpClient, config: OpenSkyConfig, clock: Clock) -> None:
        self._http = http
        self._clock = clock
        self._tokens = TokenProvider(http, config, clock)

    async def _get(self, params: dict[str, str]) -> HttpResponse:
        token = await self._tokens.get()
        try:
            return await self._http.request(
                "GET",
                STATES_URL,
                params=params or None,
                headers={"Authorization": f"Bearer {token}"},
            )
        except TransportError as error:
            raise OpenSkyTransientError(f"request failed: {error}") from None

    async def fetch_states(self, bbox: BoundingBox | None) -> FetchResult:
        """One /states/all call: the whole world when bbox is None, else that box."""
        params = bbox.as_params() if bbox else {}
        response = await self._get(params)
        if response.status == 401:  # token expired early: refresh once and retry once
            self._tokens.invalidate()
            response = await self._get(params)
            if response.status == 401:
                raise OpenSkyAuthError("OpenSky rejected a freshly issued token (HTTP 401)")
        if response.status == 429:
            retry_after = _int_header(response, "x-rate-limit-retry-after-seconds")
            raise OpenSkyRateLimited(float(retry_after) if retry_after else DEFAULT_RETRY_AFTER_S)
        if response.status >= 500:
            raise OpenSkyTransientError(f"OpenSky server error (HTTP {response.status})")
        if response.status != 200:
            raise OpenSkyError(f"unexpected reply (HTTP {response.status})")
        if not isinstance(response.body, dict):
            raise OpenSkyTransientError("reply was not a JSON object")
        parsed = parse_states(response.body, self._clock.utcnow())
        remaining = _int_header(response, "x-rate-limit-remaining")
        return FetchResult(parsed.events, parsed.dropped, remaining)


# ---------------------------------------------------------------- the source


class OpenSkySource:
    """Polls OpenSky on the credit budget and yields one Batch per successful call."""

    name = "opensky"

    def __init__(self, client: OpenSkyClient, config: OpenSkyConfig, clock: Clock) -> None:
        self._client = client
        self._config = config
        self._clock = clock
        self.outcomes: Counter[str] = Counter()

    def _scheduler(self) -> BudgetScheduler:
        return BudgetScheduler(
            [
                Tier("world", self._config.world_interval_s, WORLD_CREDIT_COST, None),
                Tier(
                    "focus",
                    self._config.focus_interval_s,
                    self._config.focus.credit_cost,
                    self._config.focus,
                ),
            ],
            start=self._clock.monotonic(),
        )

    async def batches(self) -> AsyncIterator[Batch]:
        scheduler = self._scheduler()
        clock = self._clock
        while True:
            wait = scheduler.ready_at() - clock.monotonic()
            if wait > 0:
                await clock.sleep(wait)
            tier = scheduler.next_tier()
            now = clock.monotonic()
            try:
                result = await self._client.fetch_states(tier.bbox)
            except OpenSkyRateLimited as error:
                self.outcomes["rate_limited"] += 1
                log.warning("opensky rate limited; pausing %.0f s", error.retry_after_s)
                scheduler.on_rate_limited(now=now, retry_after_s=error.retry_after_s)
                continue
            except OpenSkyAuthError as error:
                self.outcomes["auth_error"] += 1
                log.error("opensky authentication failed: %s", error)
                scheduler.on_auth_failure(now=now)
                continue
            except OpenSkyTransientError as error:
                self.outcomes["transient_error"] += 1
                log.warning("opensky request failed, will back off: %s", error)
                scheduler.on_failure(now=now)
                continue
            except OpenSkyError as error:
                self.outcomes["error"] += 1
                log.error("opensky request rejected: %s", error)
                scheduler.on_failure(now=now)
                continue
            self.outcomes["ok"] += 1
            scheduler.on_success(
                tier,
                now=now,
                remaining=result.remaining,
                seconds_to_reset=seconds_until_reset(
                    clock.utcnow(), self._config.credit_reset_utc_hour
                ),
            )
            yield Batch(
                source=self.name,
                tier=tier.name,
                events=result.events,
                dropped=dict(result.dropped),
                credits_remaining=result.remaining,
            )
