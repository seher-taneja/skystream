"""Tests for the thin httpx wrapper, using httpx's built-in mock transport (no network)."""

import httpx
import pytest

from skystream_ingest.http import TransportError
from skystream_ingest.httpx_client import HttpxClient

pytestmark = pytest.mark.anyio


async def test_json_body_is_parsed_and_header_names_are_lowercased() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["lamin"] == "29.5"
        assert request.headers["authorization"] == "Bearer t"
        return httpx.Response(200, json={"a": 1}, headers={"X-Rate-Limit-Remaining": "3000"})

    client = HttpxClient(transport=httpx.MockTransport(handler))
    response = await client.request(
        "GET",
        "https://example.test/x",
        params={"lamin": "29.5"},
        headers={"Authorization": "Bearer t"},
    )
    assert response.status == 200
    assert response.body == {"a": 1}
    assert response.headers["x-rate-limit-remaining"] == "3000"
    await client.aclose()


async def test_form_data_is_sent_url_encoded() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["content-type"] == "application/x-www-form-urlencoded"
        assert request.content == b"grant_type=client_credentials"
        return httpx.Response(200, json={})

    client = HttpxClient(transport=httpx.MockTransport(handler))
    await client.request(
        "POST", "https://example.test/t", data={"grant_type": "client_credentials"}
    )
    await client.aclose()


async def test_a_non_json_body_gives_none() -> None:
    client = HttpxClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(502, text="<html>bad</html>"))
    )
    response = await client.request("GET", "https://example.test/x")
    assert response.status == 502
    assert response.body is None
    await client.aclose()


async def test_network_failures_become_transport_errors() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom")

    client = HttpxClient(transport=httpx.MockTransport(handler))
    with pytest.raises(TransportError):
        await client.request("GET", "https://example.test/x")
    await client.aclose()
