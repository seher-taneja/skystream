"""The real HTTP client, a thin wrapper around httpx."""

from collections.abc import Mapping
from typing import Any

import httpx

from skystream_ingest.http import HttpResponse, TransportError


class HttpxClient:
    def __init__(
        self, *, timeout_s: float = 30.0, transport: httpx.AsyncBaseTransport | None = None
    ) -> None:
        self._client = httpx.AsyncClient(timeout=timeout_s, transport=transport)

    async def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, str] | None = None,
        data: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> HttpResponse:
        try:
            response = await self._client.request(
                method, url, params=params, data=data, headers=headers
            )
        except httpx.TransportError as error:
            raise TransportError(type(error).__name__) from None
        try:
            body: Any = response.json()
        except ValueError:
            body = None
        lowered = {name.lower(): value for name, value in response.headers.items()}
        return HttpResponse(status=response.status_code, headers=lowered, body=body)

    async def aclose(self) -> None:
        await self._client.aclose()
