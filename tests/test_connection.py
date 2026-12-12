from __future__ import annotations

import asyncio
import json
from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.metadata import version
from threading import Thread

import pytest

from rapidfolio_connection_sdk import (
    Connection,
    InvocationContext,
    JsonValue,
    RunnerError,
    TokenRejectedError,
)

TOKEN = "run_sandbox_test"
REGISTER = "/v1/connect/register"
POLL = "/v1/connect/poll?limit=1"
RESULT = "/v1/connect/result"
HEARTBEAT = "/v1/connect/heartbeat"
INPUT_SCHEMA: dict[str, JsonValue] = {
    "type": "object",
    "required": ["loanNumber"],
    "properties": {"loanNumber": {"type": "string"}},
}
OUTPUT_SCHEMA: dict[str, JsonValue] = {"type": "object"}


@dataclass(frozen=True)
class Request:
    method: str
    path: str
    headers: dict[str, str]
    body: object


@dataclass
class MockRunner:
    url: str
    requests: list[Request]
    responses: deque[tuple[int, JsonValue]]

    def respond(self, status: int, body: JsonValue = None) -> None:
        self.responses.append((status, body))


@pytest.fixture
def runner() -> Iterator[MockRunner]:
    requests: list[Request] = []
    responses: deque[tuple[int, JsonValue]] = deque()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.respond()

        def do_POST(self) -> None:
            self.respond()

        def respond(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length)) if length else None
            requests.append(
                Request(
                    self.command, self.path, {k.lower(): v for k, v in self.headers.items()}, body
                )
            )
            status, response = responses.popleft() if responses else (500, None)
            data = json.dumps(response).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, format: str, *args: object) -> None:
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as http:
        thread = Thread(target=http.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        try:
            yield MockRunner(f"http://127.0.0.1:{http.server_port}", requests, responses)
        finally:
            http.shutdown()
            thread.join()


def poll_with(args: JsonValue) -> dict[str, JsonValue]:
    return {
        "invocations": [
            {
                "id": "claim-id",
                "functionName": "getLoan",
                "args": args,
                "context": {
                    "id": "claim-id",
                    "environment": "sandbox",
                    "runId": "run-id",
                    "procedureId": "procedure-id",
                    "procedureVersion": "7",
                },
            }
        ],
        "queueDepth": 0,
    }


def test_register_poll_heartbeat_result_retry_and_drain(runner: MockRunner) -> None:
    runner.respond(200)
    runner.respond(200, {"invocations": [], "queueDepth": 0})
    runner.respond(200, poll_with({"loanNumber": "42"}))
    runner.respond(200)
    runner.respond(503)
    runner.respond(200)
    handled: list[tuple[JsonValue, InvocationContext]] = []

    async def scenario() -> None:
        stop = asyncio.Event()

        async def handler(args: JsonValue, context: InvocationContext) -> JsonValue:
            handled.append((args, context))
            stop.set()
            await context.heartbeat()
            await context.heartbeat()
            return {"status": "current"}

        connection = Connection(token=TOKEN, base_url=runner.url, worker_id="test-worker")
        connection.register(
            "getLoan",
            description="Read a loan",
            input_schema=INPUT_SCHEMA,
            output_schema=OUTPUT_SCHEMA,
            handler=handler,
            is_retryable=False,
        )
        await asyncio.wait_for(connection.run(stop), timeout=10)

    asyncio.run(scenario())

    assert [(request.method, request.path) for request in runner.requests] == [
        ("POST", REGISTER),
        ("GET", POLL),
        ("GET", POLL),
        ("POST", HEARTBEAT),
        ("POST", RESULT),
        ("POST", RESULT),
    ]
    sdk_version = version("rapidfolio-connection-sdk")
    for request in runner.requests:
        assert request.headers["authorization"] == f"Bearer {TOKEN}"
        assert request.headers["x-sdk-version"] == sdk_version
        assert request.headers["x-worker-id"] == "test-worker"
    assert runner.requests[0].body == {
        "sdkVersion": sdk_version,
        "immutableContracts": True,
        "functions": [
            {
                "name": "getLoan",
                "description": "Read a loan",
                "inputSchema": INPUT_SCHEMA,
                "outputSchema": OUTPUT_SCHEMA,
                "isRetryable": False,
            }
        ],
    }
    assert runner.requests[-3].body == {"invocationId": "claim-id"}
    assert (
        runner.requests[-2].body
        == runner.requests[-1].body
        == {
            "invocationId": "claim-id",
            "success": True,
            "data": {"status": "current"},
        }
    )
    [(args, ctx)] = handled
    assert args == {"loanNumber": "42"}
    assert (ctx.id, ctx.environment, ctx.run_id, ctx.procedure_id, ctx.procedure_version) == (
        "claim-id",
        "sandbox",
        "run-id",
        "procedure-id",
        "7",
    )


@pytest.mark.parametrize(
    ("args", "result", "code", "should_run"),
    [
        ({"loanNumber": 42}, {}, "INVALID_ARGUMENTS", False),
        ({"loanNumber": "42"}, "unexpected type", "INVALID_OUTPUT", True),
        ({"loanNumber": "42"}, {"large": "a" * (512 * 1024)}, "EXECUTION_ERROR", True),
    ],
)
def test_invalid_payload_reports_failure(
    runner: MockRunner, args: JsonValue, result: JsonValue, code: str, should_run: bool
) -> None:
    runner.respond(200)
    runner.respond(200, poll_with(args))
    runner.respond(200)
    runner.respond(401)

    calls: list[JsonValue] = []

    async def handler(args: JsonValue, context: InvocationContext) -> JsonValue:
        calls.append(args)
        return result

    async def scenario() -> None:
        connection = Connection(token=TOKEN, base_url=runner.url)
        connection.register(
            "getLoan",
            description="Read a loan",
            input_schema=INPUT_SCHEMA,
            output_schema=OUTPUT_SCHEMA,
            handler=handler,
        )
        with pytest.raises(TokenRejectedError):
            await asyncio.wait_for(connection.run(asyncio.Event()), timeout=10)

    asyncio.run(scenario())

    assert calls == ([args] if should_run else [])
    assert [request.path for request in runner.requests] == [REGISTER, POLL, RESULT, POLL]
    body = runner.requests[2].body
    assert isinstance(body, dict)
    assert body["invocationId"] == "claim-id"
    assert body["success"] is False
    assert body["error"]["code"] == code


@pytest.mark.parametrize(("status", "error"), [(401, TokenRejectedError), (409, RunnerError)])
def test_registration_client_error_stops_worker(
    runner: MockRunner, status: int, error: type[RunnerError]
) -> None:
    runner.respond(status)

    async def handler(args: JsonValue, context: InvocationContext) -> JsonValue:
        return None

    async def scenario() -> None:
        connection = Connection(token=TOKEN, base_url=runner.url)
        connection.register(
            "getLoan", description="Read a loan", input_schema=INPUT_SCHEMA, handler=handler
        )
        with pytest.raises(error):
            await asyncio.wait_for(connection.run(asyncio.Event()), timeout=10)

    asyncio.run(scenario())
    assert [request.path for request in runner.requests] == [REGISTER]


def test_poll_configuration_error_stops_worker(runner: MockRunner) -> None:
    runner.respond(200)
    runner.respond(404)

    async def handler(args: JsonValue, context: InvocationContext) -> JsonValue:
        return None

    async def scenario() -> None:
        connection = Connection(token=TOKEN, base_url=runner.url)
        connection.register(
            "getLoan", description="Read a loan", input_schema=INPUT_SCHEMA, handler=handler
        )
        with pytest.raises(RunnerError, match="HTTP 404"):
            await asyncio.wait_for(connection.run(asyncio.Event()), timeout=10)

    asyncio.run(scenario())
    assert [request.path for request in runner.requests] == [REGISTER, POLL]


def test_runner_url_requires_an_origin() -> None:
    with pytest.raises(ValueError, match="runner origin"):
        Connection(base_url="https://run.rapidfolio.com/prefix")
