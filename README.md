# Rapidfolio Connection SDK for Python

Expose internal Python functions to Rapidfolio procedures through a Private Connection.
This worker makes outbound HTTPS requests to Rapidfolio. It requires no inbound port.

Report security issues through the [private vulnerability form](https://github.com/rapidfolio/connection-sdk-python/security/advisories/new).

## Install from source

Requires Python 3.11 or newer. In a virtual environment, run:

```sh
python -m pip install .
```

## Connect a handler

Create a Private Connection in Rapidfolio and set `RAPID_TOKEN` to the token for the
environment you want to serve. Run this code in a process that can reach both
Rapidfolio and the systems your handler calls.

```python
import asyncio
import signal

from rapidfolio_connection_sdk import Connection, InvocationContext, JsonValue


async def get_loan(args: JsonValue, ctx: InvocationContext) -> JsonValue:
    assert isinstance(args, dict)
    assert isinstance(args["loanNumber"], str)
    return {"number": args["loanNumber"], "status": "current"}


async def main() -> None:
    connection = Connection()
    connection.register(
        "getLoan",
        description="Read a loan by its number",
        input_schema={
            "type": "object",
            "properties": {"loanNumber": {"type": "string"}},
            "required": ["loanNumber"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {"number": {"type": "string"}, "status": {"type": "string"}},
            "required": ["number", "status"],
        },
        handler=get_loan,
    )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)  # Unix worker
    await connection.run(stop)


asyncio.run(main())
```

- Each worker runs one handler at a time. Set the stop event to finish the
  current poll and any invocation it claims before exiting. Use timeouts for
  calls to internal services so shutdown can finish. Allow at least 40 seconds
  for an idle poll to finish, plus the longest handler timeout.
- Use simple JSON Schema object properties, required fields, primitive types,
  and enums. Register the same catalog in Sandbox and Live initially. To change
  an existing function contract, register the replacement under a new name.
- Call `await ctx.heartbeat()` periodically while a longer handler makes
  progress. A heartbeat extends the claim. The procedure still has its own
  timeout. A lost result does not tell you whether an upstream side effect
  happened, so start with read-only handlers.
- The default runner is `https://api.rapidfolio.com`. Set `RAPID_API_URL` to
  override it with another HTTPS origin. Set `RAPID_WORKER_ID` to attach a
  stable diagnostic ID.
- See the [Private Connection wire protocol](https://github.com/rapidfolio/connection-sdk-node/blob/1adc69cdbbf6ab020601d71f7154969f67cf6065/docs/private-connection-protocol.md)
  for endpoint and lease details.

## Development

```sh
uv sync --locked
uv run --locked pytest
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
uv build --no-sources
uv run --locked twine check --strict dist/*
```

## Releasing

Maintainers publish from a GitHub Release tagged `v<version>` on a commit already merged to `main`. The tag must match `project.version` in `pyproject.toml`. The `release.yml` workflow builds and checks the distributions before publishing through the `pypi` GitHub environment and PyPI Trusted Publishing.
