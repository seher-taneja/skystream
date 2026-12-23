import asyncio
import json

import pytest

from skystream_ingest.observability import HealthState, ObservabilityServer

pytestmark = pytest.mark.anyio


def test_health_is_ok_during_the_startup_grace_period() -> None:
    health = HealthState(started_at=0.0, max_age_s=600.0)
    assert health.check(now=100.0).healthy


def test_health_fails_if_no_poll_ever_succeeded_after_the_grace_period() -> None:
    health = HealthState(started_at=0.0, max_age_s=600.0)
    result = health.check(now=601.0)
    assert not result.healthy
    assert "no successful poll" in result.reason


def test_health_is_ok_after_a_recent_success_and_fails_when_it_gets_old() -> None:
    health = HealthState(started_at=0.0, max_age_s=600.0)
    health.poll_succeeded(now=1000.0)
    assert health.check(now=1500.0).healthy
    stale = health.check(now=1601.0)
    assert not stale.healthy
    assert stale.seconds_since_last_poll == pytest.approx(601.0)


async def http(port: int, request: bytes) -> tuple[int, dict[str, str], bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(request)
    await writer.drain()
    raw = await asyncio.wait_for(reader.read(), timeout=5)
    writer.close()
    head, _, body = raw.partition(b"\r\n\r\n")
    lines = head.decode().split("\r\n")
    status = int(lines[0].split()[1])
    headers = {k.lower(): v for k, v in (line.split(": ", 1) for line in lines[1:])}
    return status, headers, body


async def get(port: int, path: str) -> tuple[int, dict[str, str], bytes]:
    return await http(port, f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())


async def started(healthy: bool = True) -> ObservabilityServer:
    health = HealthState(started_at=0.0, max_age_s=600.0)
    now = 10.0 if healthy else 5000.0
    server = ObservabilityServer(
        render_metrics=lambda: b"skystream_test 1\n",
        health=health,
        now=lambda: now,
        host="127.0.0.1",
        port=0,
    )
    await server.start()
    return server


async def test_metrics_endpoint_serves_the_prometheus_text() -> None:
    server = await started()
    try:
        status, headers, body = await get(server.port, "/metrics")
    finally:
        await server.stop()
    assert status == 200
    assert body == b"skystream_test 1\n"
    assert headers["content-type"].startswith("text/plain")


async def test_healthz_returns_200_with_json_when_healthy() -> None:
    server = await started()
    try:
        status, headers, body = await get(server.port, "/healthz")
    finally:
        await server.stop()
    assert status == 200
    assert headers["content-type"] == "application/json"
    assert json.loads(body)["status"] == "ok"


async def test_healthz_returns_503_when_unhealthy() -> None:
    server = await started(healthy=False)
    try:
        status, _, body = await get(server.port, "/healthz")
    finally:
        await server.stop()
    assert status == 503
    assert json.loads(body)["status"] == "unhealthy"


async def test_unknown_paths_404_other_methods_405_and_garbage_400() -> None:
    server = await started()
    try:
        assert (await get(server.port, "/nope"))[0] == 404
        assert (await http(server.port, b"POST /metrics HTTP/1.1\r\n\r\n"))[0] == 405
        assert (await http(server.port, b"garbage\r\n\r\n"))[0] == 400
    finally:
        await server.stop()
