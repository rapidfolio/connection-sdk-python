import asyncio
import logging

import httpx

from ._protocol import Invocation, RunnerError, TokenRejectedError, parse_poll

log = logging.getLogger(__name__)


class RunnerClient:
    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http

    async def register(self, body: bytes) -> None:
        for attempt in range(3):
            if attempt:
                await asyncio.sleep(attempt)
            try:
                await self._request("POST", "/v1/connect/register", body)
            except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code < 500:
                    raise RunnerError(
                        f"Registration failed (HTTP {exc.response.status_code})."
                    ) from None
                if attempt == 2:
                    raise RunnerError("Registration failed after three attempts.") from None
            else:
                return

    async def poll(self) -> Invocation | None:
        response = await self._request("GET", "/v1/connect/poll?limit=1")
        return parse_poll(response.content)

    async def post_result(self, body: bytes) -> None:
        for attempt in range(2):
            if attempt:
                await asyncio.sleep(2)
            try:
                await self._request("POST", "/v1/connect/result", body)
            except httpx.RequestError:
                continue
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code < 500 and exc.response.status_code != 429:
                    break
            else:
                return
        log.warning("Runner did not acknowledge the invocation result.")

    async def heartbeat(self, body: bytes) -> None:
        try:
            await self._request("POST", "/v1/connect/heartbeat", body)
        except (httpx.HTTPError, TokenRejectedError):
            log.warning("Runner did not acknowledge the invocation heartbeat.")

    async def _request(
        self, method: str, endpoint: str, body: bytes | None = None
    ) -> httpx.Response:
        response = await self._http.request(method, endpoint, content=body)
        if response.status_code == 401:
            raise TokenRejectedError("Runner rejected the connection token.")
        return response.raise_for_status()
