import pytest

from skystream_ingest.config import OpenSkyConfig
from skystream_ingest.geo import BoundingBox
from skystream_ingest.opensky import (
    STATES_URL,
    TOKEN_URL,
    OpenSkyAuthError,
    OpenSkyClient,
    OpenSkyError,
    OpenSkyRateLimited,
    OpenSkyTransientError,
)
from tests.fakes import FakeClock, FakeHttp, fixture, ok, status, transport_error

pytestmark = pytest.mark.anyio

SECRET = "super-secret-value"
FOCUS = BoundingBox(29.5, -99.5, 34.5, -94.5)


def build() -> tuple[OpenSkyClient, FakeHttp, FakeClock]:
    http = FakeHttp()
    clock = FakeClock()
    config = OpenSkyConfig(client_id="my-client", client_secret=SECRET)
    return OpenSkyClient(http, config, clock), http, clock


def script_token(http: FakeHttp, *, second: bool = False) -> None:
    bodies = [fixture("token.json")] + ([fixture("token2.json")] if second else [])
    http.script("openid-connect/token", [ok(b) for b in bodies])


async def test_fetch_returns_events_and_the_credits_left() -> None:
    client, http, _ = build()
    script_token(http)
    http.script("states/all", [ok(fixture("states_world.json"), x_rate_limit_remaining="3744")])
    result = await client.fetch_states(None)
    assert len(result.events) == 5
    assert result.remaining == 3744
    assert result.dropped["no_position"] == 1


async def test_token_request_uses_client_credentials_form_and_states_request_uses_bearer() -> None:
    client, http, _ = build()
    script_token(http)
    http.script("states/all", [ok(fixture("states_empty.json"))])
    await client.fetch_states(FOCUS)

    token_call = http.calls_to("openid-connect/token")[0]
    assert token_call.method == "POST"
    assert token_call.url == TOKEN_URL
    assert token_call.data == {
        "grant_type": "client_credentials",
        "client_id": "my-client",
        "client_secret": SECRET,
    }
    states_call = http.calls_to("states/all")[0]
    assert states_call.url == STATES_URL
    assert states_call.headers == {"Authorization": "Bearer fake-token-1"}
    assert states_call.params == FOCUS.as_params()


async def test_the_secret_is_only_ever_sent_in_the_token_request_body() -> None:
    client, http, _ = build()
    script_token(http)
    http.script("states/all", [ok(fixture("states_empty.json"))])
    await client.fetch_states(None)
    states_call = http.calls_to("states/all")[0]
    assert SECRET not in str(states_call)
    assert states_call.params in (None, {})


async def test_world_request_sends_no_bounding_box() -> None:
    client, http, _ = build()
    script_token(http)
    http.script("states/all", [ok(fixture("states_empty.json"))])
    await client.fetch_states(None)
    assert not http.calls_to("states/all")[0].params


async def test_token_is_cached_between_requests() -> None:
    client, http, _ = build()
    script_token(http)
    http.script("states/all", [ok(fixture("states_empty.json"))], repeat_last=True)
    await client.fetch_states(None)
    await client.fetch_states(None)
    assert len(http.calls_to("openid-connect/token")) == 1


async def test_token_is_refreshed_before_its_30_minute_expiry() -> None:
    client, http, clock = build()
    script_token(http, second=True)
    http.script("states/all", [ok(fixture("states_empty.json"))], repeat_last=True)
    await client.fetch_states(None)
    clock.advance(1800 - 30)  # inside the 60-second safety margin
    await client.fetch_states(None)
    assert len(http.calls_to("openid-connect/token")) == 2
    assert http.calls_to("states/all")[1].headers == {"Authorization": "Bearer fake-token-2"}


async def test_a_401_refreshes_the_token_once_and_retries() -> None:
    client, http, _ = build()
    script_token(http, second=True)
    http.script("states/all", [status(401), ok(fixture("states_empty.json"))])
    result = await client.fetch_states(None)
    assert result.events == []
    assert len(http.calls_to("openid-connect/token")) == 2
    assert len(http.calls_to("states/all")) == 2


async def test_two_401s_in_a_row_raise_an_auth_error_and_do_not_loop() -> None:
    client, http, _ = build()
    script_token(http, second=True)
    http.script("states/all", [status(401), status(401)])
    with pytest.raises(OpenSkyAuthError):
        await client.fetch_states(None)
    assert len(http.calls_to("states/all")) == 2


async def test_a_rejected_token_request_is_an_auth_error_without_the_secret() -> None:
    client, http, _ = build()
    http.script("openid-connect/token", [status(401, {"error": "invalid_client"})])
    with pytest.raises(OpenSkyAuthError) as info:
        await client.fetch_states(None)
    assert SECRET not in str(info.value)


async def test_a_429_raises_rate_limited_with_the_retry_time() -> None:
    client, http, _ = build()
    script_token(http)
    http.script("states/all", [status(429, x_rate_limit_retry_after_seconds="120")])
    with pytest.raises(OpenSkyRateLimited) as info:
        await client.fetch_states(None)
    assert info.value.retry_after_s == 120.0


async def test_a_429_without_the_header_falls_back_to_a_minute() -> None:
    client, http, _ = build()
    script_token(http)
    http.script("states/all", [status(429)])
    with pytest.raises(OpenSkyRateLimited) as info:
        await client.fetch_states(None)
    assert info.value.retry_after_s == 60.0


async def test_server_errors_and_network_failures_are_transient() -> None:
    client, http, _ = build()
    script_token(http)
    http.script("states/all", [status(503), transport_error(), ok("not a json object")])
    for _ in range(3):
        with pytest.raises(OpenSkyTransientError):
            await client.fetch_states(None)


async def test_other_client_errors_are_reported_not_retried() -> None:
    client, http, _ = build()
    script_token(http)
    http.script("states/all", [status(400)])
    with pytest.raises(OpenSkyError) as info:
        await client.fetch_states(None)
    assert not isinstance(info.value, OpenSkyTransientError)
