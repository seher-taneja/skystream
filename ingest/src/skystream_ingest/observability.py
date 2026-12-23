"""A tiny HTTP server: /metrics for Prometheus and /healthz for Docker and the load balancer.

Hand-written on asyncio streams so the collector needs no web framework (memory budget ~60 MB).
It answers GET only, reads only the request line, and never echoes request data back.
"""

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass

log = logging.getLogger(__name__)

GRACE_S = 600.0


@dataclass(frozen=True)
class HealthCheck:
    healthy: bool
    reason: str
    seconds_since_last_poll: float | None


class HealthState:
    """Healthy while polls keep succeeding; a fresh process gets a grace period to start up."""

    def __init__(self, started_at: float, max_age_s: float = GRACE_S) -> None:
        self._started_at = started_at
        self._max_age_s = max_age_s
        self._last_success: float | None = None

    def poll_succeeded(self, now: float) -> None:
        self._last_success = now

    def check(self, now: float) -> HealthCheck:
        if self._last_success is None:
            if now - self._started_at <= self._max_age_s:
                return HealthCheck(True, "starting", None)
            return HealthCheck(False, "no successful poll since start", None)
        age = now - self._last_success
        if age <= self._max_age_s:
            return HealthCheck(True, "ok", age)
        return HealthCheck(False, f"no successful poll for {age:.0f} s", age)


class ObservabilityServer:
    def __init__(
        self,
        render_metrics: Callable[[], bytes],
        health: HealthState,
        now: Callable[[], float],
        host: str,
        port: int,
    ) -> None:
        self._render_metrics = render_metrics
        self._health = health
        self._now = now
        self._host = host
        self._port = port
        self._server: asyncio.Server | None = None

    @property
    def port(self) -> int:
        """The port actually bound (useful when 0 was requested)."""
        assert self._server is not None and self._server.sockets
        return int(self._server.sockets[0].getsockname()[1])

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, self._host, self._port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await asyncio.wait_for(reader.readline(), timeout=5)
            parts = line.decode("latin-1").split()
            if len(parts) != 3 or not parts[2].startswith("HTTP/"):
                response = self._response(400, b"bad request\n")
            elif parts[0] != "GET":
                response = self._response(405, b"method not allowed\n")
            else:
                response = self._route(parts[1].split("?", 1)[0])
            writer.write(response)
            await writer.drain()
        except TimeoutError, ConnectionError:
            pass
        finally:
            writer.close()

    def _route(self, path: str) -> bytes:
        if path == "/metrics":
            return self._response(
                200, self._render_metrics(), "text/plain; version=0.0.4; charset=utf-8"
            )
        if path == "/healthz":
            check = self._health.check(self._now())
            body = json.dumps(
                {
                    "status": "ok" if check.healthy else "unhealthy",
                    "reason": check.reason,
                    "seconds_since_last_poll": check.seconds_since_last_poll,
                }
            ).encode()
            return self._response(200 if check.healthy else 503, body, "application/json")
        return self._response(404, b"not found\n")

    @staticmethod
    def _response(status: int, body: bytes, content_type: str = "text/plain") -> bytes:
        reasons = {
            200: "OK",
            400: "Bad Request",
            404: "Not Found",
            405: "Method Not Allowed",
            503: "Service Unavailable",
        }
        head = (
            f"HTTP/1.1 {status} {reasons[status]}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        )
        return head.encode("ascii") + body
