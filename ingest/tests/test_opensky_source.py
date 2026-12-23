from collections.abc import AsyncIterator, Callable

import pytest
from pytest import MonkeyPatch

from skystream_ingest.config import OpenSkyConfig
from skystream_ingest.geo import BoundingBox
from skystream_ingest.opensky import FetchResult, OpenSkyClient, OpenSkySource
from skystream_ingest.sources import Batch
from tests.fakes import FakeClock, FakeHttp, fixture, ok, status, transport_error

pytestmark = pytest.mark.anyio


def build(
    observer: Callable[[str, str], None] | None = None,
) -> tuple[OpenSkySource, FakeHttp, FakeClock]:
    http = FakeHttp()
    clock = FakeClock()
    http.script("openid-connect/token", [ok(fixture("token.json"))], repeat_last=True)
    config = OpenSkyConfig(client_id="id", client_secret="fake")
    source = OpenSkySource(OpenSkyClient(http, config, clock), config, clock, observer=observer)
    return source, http, clock


async def take(source: OpenSkySource, count: int, clock: FakeClock) -> list[tuple[str, float]]:
    batches: AsyncIterator[Batch] = source.batches()
    seen: list[tuple[str, float]] = []
    async for batch in batches:
        seen.append((batch.tier, clock.monotonic()))
        if len(seen) == count:
            break
    return seen


async def test_world_every_150_seconds_and_focus_every_60() -> None:
    source, http, clock = build()
    http.script("states/all", [ok(fixture("states_empty.json"))], repeat_last=True)
    seen = await take(source, 7, clock)
    assert seen == [
        ("world", 0.0),
        ("focus", 0.0),
        ("focus", 60.0),
        ("focus", 120.0),
        ("world", 150.0),
        ("focus", 180.0),
        ("focus", 240.0),
    ]


async def test_batches_carry_events_drop_counts_and_credits() -> None:
    source, http, clock = build()
    http.script(
        "states/all",
        [ok(fixture("states_world.json"), x_rate_limit_remaining="3996")],
        repeat_last=True,
    )
    batch = await anext(source.batches())
    assert batch.source == "opensky"
    assert batch.tier == "world"
    assert len(batch.events) == 5
    assert batch.dropped["malformed_row"] == 3
    assert batch.credits_remaining == 3996


async def test_world_request_has_no_box_and_focus_request_has_the_box() -> None:
    source, http, clock = build()
    http.script("states/all", [ok(fixture("states_empty.json"))], repeat_last=True)
    await take(source, 2, clock)
    world_call, focus_call = http.calls_to("states/all")
    assert not world_call.params
    assert focus_call.params == {
        "lamin": "29.5",
        "lomin": "-99.5",
        "lamax": "34.5",
        "lomax": "-94.5",
    }


async def test_a_429_pauses_for_the_time_the_server_asked_for() -> None:
    source, http, clock = build()
    http.script(
        "states/all",
        [
            ok(fixture("states_empty.json")),  # world at t=0
            status(429, x_rate_limit_retry_after_seconds="120"),  # focus at t=0
            ok(fixture("states_empty.json")),  # focus again at t=120
            ok(fixture("states_empty.json")),  # world at t=150
        ],
    )
    seen = await take(source, 3, clock)
    assert seen == [("world", 0.0), ("focus", 120.0), ("world", 150.0)]
    assert source.outcomes["rate_limited"] == 1


async def test_a_server_error_backs_off_5_seconds_then_carries_on() -> None:
    source, http, clock = build()
    http.script(
        "states/all",
        [status(503), ok(fixture("states_empty.json")), ok(fixture("states_empty.json"))],
    )
    seen = await take(source, 2, clock)
    assert seen == [("world", 5.0), ("focus", 5.0)]
    assert source.outcomes["transient_error"] == 1


async def test_network_errors_do_not_stop_the_source() -> None:
    source, http, clock = build()
    http.script(
        "states/all",
        [transport_error(), transport_error(), ok(fixture("states_empty.json"))],
    )
    seen = await take(source, 1, clock)
    assert seen == [("world", 15.0)]  # 5 s then 10 s of backoff
    assert source.outcomes["transient_error"] == 2


async def test_failed_authentication_waits_a_minute_and_tries_again() -> None:
    source, http, clock = build()
    http.script(
        "states/all",
        [status(401), status(401), ok(fixture("states_empty.json"))],
    )
    http.script("openid-connect/token", [ok(fixture("token2.json"))], repeat_last=True)
    seen = await take(source, 1, clock)
    assert seen == [("world", 60.0)]
    assert source.outcomes["auth_error"] == 1


async def test_low_credits_slow_the_next_request_down() -> None:
    source, http, clock = build()
    http.script(
        "states/all",
        [ok(fixture("states_empty.json"), x_rate_limit_remaining="100")],
        repeat_last=True,
    )
    seen = await take(source, 3, clock)
    gaps = [b - a for (_, a), (_, b) in zip(seen, seen[1:], strict=False)]
    assert gaps[1] > 60.0 * 3  # the focus tier waits much longer than its normal 60 s


async def test_the_observer_hears_every_outcome_including_failures() -> None:
    heard: list[tuple[str, str]] = []
    source, http, clock = build(observer=lambda tier, outcome: heard.append((tier, outcome)))
    http.script(
        "states/all",
        [
            status(429, x_rate_limit_retry_after_seconds="10"),
            ok(fixture("states_empty.json")),
            status(503),
            ok(fixture("states_empty.json")),
        ],
    )
    await take(source, 2, clock)
    assert heard == [
        ("world", "rate_limited"),
        ("world", "ok"),
        ("focus", "transient_error"),
        ("focus", "ok"),
    ]


async def test_an_unexpected_error_is_logged_and_retried_instead_of_ending_the_source(
    monkeypatch: MonkeyPatch,
) -> None:
    heard: list[tuple[str, str]] = []
    source, http, clock = build(observer=lambda tier, outcome: heard.append((tier, outcome)))
    http.script("states/all", [ok(fixture("states_empty.json"))], repeat_last=True)
    real = source._client.fetch_states
    calls = 0

    async def flaky(bbox: BoundingBox | None) -> FetchResult:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise PermissionError("cannot read the schema file")
        return await real(bbox)

    monkeypatch.setattr(source._client, "fetch_states", flaky)
    seen = await take(source, 1, clock)
    assert heard == [("world", "unexpected_error"), ("world", "ok")]
    assert seen[0][1] >= 5.0  # it waited out the back-off before trying again
