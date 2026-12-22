"""A tiny HTTP interface so the OpenSky code can be tested without a network.

The real implementation is HttpxClient (httpx_client.py); tests use a scripted fake with the
same shape.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol


class TransportError(Exception):
    """The request never got an HTTP response (connection failed, timed out...)."""


@dataclass(frozen=True)
class HttpResponse:
    status: int
    headers: Mapping[str, str]  # header names in lower case
    body: Any  # parsed JSON, or None when the body was not JSON


class HttpClient(Protocol):
    async def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, str] | None = None,
        data: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> HttpResponse: ...
