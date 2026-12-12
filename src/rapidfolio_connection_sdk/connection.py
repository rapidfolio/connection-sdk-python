from __future__ import annotations

import asyncio
import logging
import os
import re
from collections.abc import Awaitable, Callable
from copy import deepcopy
from dataclasses import dataclass, field
from uuid import uuid4

import httpx
from jsonschema import Draft202012Validator

from ._client import RunnerClient
from ._protocol import (
    SDK_VERSION,
    Environment,
    Invocation,
    JsonObject,
    JsonValue,
    RunnerError,
    TokenRejectedError,
    encode_body,
)

log = logging.getLogger(__name__)
DEFAULT_RUNNER_URL = "https://run.rapidfolio.com"


@dataclass(frozen=True)
class InvocationContext:
    """Metadata for the procedure run that called a handler."""

    id: str
    environment: Environment
    run_id: str | None
    procedure_id: str | None
    procedure_version: str | None
    _heartbeat: Callable[[], Awaitable[None]] = field(repr=False)

    async def heartbeat(self) -> None:
        """Extend the claimed lease, at most once every 30 seconds."""
        await self._heartbeat()


Handler = Callable[[JsonValue, InvocationContext], Awaitable[JsonValue]]


@dataclass(frozen=True)
class _Function:
    definition: JsonObject
    input_validator: Draft202012Validator
    output_validator: Draft202012Validator | None
    handler: Handler


class Connection:
    """Register async Python handlers and serve one invocation at a time."""

    def __init__(
        self,
        *,
        token: str | None = None,
        base_url: str | None = None,
        worker_id: str | None = None,
    ) -> None:
        self._token = token
        url = httpx.URL(base_url or os.getenv("RAPID_API_URL") or DEFAULT_RUNNER_URL)
        if not url.host or url.userinfo or url.path != "/" or url.query or url.fragment:
            raise ValueError(
                "Pass a runner origin without credentials, a path, query, or fragment."
            )
        if url.scheme != "https" and (
            url.scheme != "http" or url.host not in {"127.0.0.1", "::1", "localhost"}
        ):
            raise ValueError("The runner base URL must use HTTPS outside local testing.")
        self._base_url = url
        self._worker_id = worker_id or os.getenv("RAPID_WORKER_ID") or str(uuid4())
        self._functions: dict[str, _Function] = {}
        self._running = False

    def register(
        self,
        name: str,
        *,
        description: str,
        input_schema: JsonObject,
        handler: Handler,
        output_schema: JsonObject | None = None,
        is_retryable: bool = True,
    ) -> None:
        """Add a function definition before starting the worker."""
        if self._running:
            raise RuntimeError("Register functions before starting the worker.")
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,127}", name):
            raise ValueError(
                "Function names must start with a letter and use letters, digits, or _."
            )
        if name in self._functions:
            raise ValueError(f"Function {name!r} is already registered.")
        input_schema = deepcopy(input_schema)
        Draft202012Validator.check_schema(input_schema)
        definition: JsonObject = {
            "name": name,
            "description": description,
            "isRetryable": is_retryable,
            "inputSchema": input_schema,
        }
        output_validator = None
        if output_schema is not None:
            output_schema = deepcopy(output_schema)
            Draft202012Validator.check_schema(output_schema)
            definition["outputSchema"] = output_schema
            output_validator = Draft202012Validator(output_schema)
        self._functions[name] = _Function(
            definition, Draft202012Validator(input_schema), output_validator, handler
        )

    async def run(self, stop: asyncio.Event) -> None:
        """Register and poll until stopped, finishing the currently claimed invocation."""
        if self._running:
            raise RuntimeError("The connection is already running.")
        if not self._functions:
            raise ValueError("Register at least one function before running the connection.")
        token = self._token or os.getenv("RAPID_TOKEN")
        if not token or not re.fullmatch(r"run_(sandbox|live)_[A-Za-z0-9_+/=-]+", token):
            raise ValueError("Provide a Rapidfolio Private Connection token or set RAPID_TOKEN.")
        if stop.is_set():
            return

        body = encode_body(
            {
                "sdkVersion": SDK_VERSION,
                "immutableContracts": True,
                "functions": [fn.definition for fn in self._functions.values()],
            }
        )
        self._running = True
        try:
            async with httpx.AsyncClient(
                base_url=self._base_url,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Content-Type": "application/json",
                    "X-SDK-Version": SDK_VERSION,
                    "X-Worker-ID": self._worker_id,
                },
                timeout=httpx.Timeout(35, connect=5),
                follow_redirects=False,
            ) as http:
                client = RunnerClient(http)
                await client.register(body)
                await self._poll(client, stop)
        finally:
            self._running = False

    async def _poll(self, client: RunnerClient, stop: asyncio.Event) -> None:
        delay = 1
        while not stop.is_set():
            try:
                task = await client.poll()
            except TokenRejectedError:
                raise
            except (httpx.HTTPError, RunnerError) as exc:
                if isinstance(exc, httpx.HTTPStatusError):
                    status = exc.response.status_code
                    if status < 500 and status != 429:
                        raise RunnerError(f"Polling failed (HTTP {status}).") from None
                log.warning("Polling the Rapidfolio runner failed. Retrying in %s seconds.", delay)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=delay)
                except TimeoutError:
                    delay = min(2 * delay, 60)
                continue
            delay = 1
            if task is not None:
                await client.post_result(await self._execute(client, task))

    async def _execute(self, client: RunnerClient, task: Invocation) -> bytes:
        fn = self._functions.get(task.name)
        if fn is None:
            return _failure(task.id, "FUNCTION_NOT_FOUND", "Function is not registered.")

        next_heartbeat_at = 0.0

        async def heartbeat() -> None:
            nonlocal next_heartbeat_at
            now = asyncio.get_running_loop().time()
            if now >= next_heartbeat_at:
                next_heartbeat_at = now + 30
                await client.heartbeat(encode_body({"invocationId": task.id}))

        context = InvocationContext(
            task.id,
            task.environment,
            task.run_id,
            task.procedure_id,
            task.procedure_version,
            heartbeat,
        )
        try:
            if not fn.input_validator.is_valid(task.args):
                return _failure(
                    task.id, "INVALID_ARGUMENTS", "Arguments do not match input schema."
                )
            result = await fn.handler(task.args, context)
            if fn.output_validator and not fn.output_validator.is_valid(result):
                return _failure(task.id, "INVALID_OUTPUT", "Result does not match output schema.")
            return encode_body({"invocationId": task.id, "success": True, "data": result})
        except Exception:
            log.warning("Invocation %s failed while executing %s.", task.id, task.name)
            return _failure(task.id, "EXECUTION_ERROR", "The connection handler failed.")


def _failure(invocation_id: str, code: str, message: str) -> bytes:
    return encode_body(
        {
            "invocationId": invocation_id,
            "success": False,
            "error": {"code": code, "message": message},
        }
    )
