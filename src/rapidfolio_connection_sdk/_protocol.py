from __future__ import annotations

import json
from dataclasses import dataclass
from importlib.metadata import version
from typing import Literal, TypeAlias

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

JsonValue: TypeAlias = "str | int | float | bool | None | list[JsonValue] | dict[str, JsonValue]"
JsonObject: TypeAlias = dict[str, JsonValue]
Environment: TypeAlias = Literal["sandbox", "live"]

SDK_VERSION = version("rapidfolio-connection-sdk")
MAX_BODY_BYTES = 512 * 1024


class RunnerError(RuntimeError):
    """The worker could not communicate with the Rapidfolio runner."""


class TokenRejectedError(RunnerError):
    """The runner rejected the connection token."""


@dataclass(frozen=True)
class Invocation:
    id: str
    name: str
    args: JsonValue
    environment: Environment
    run_id: str | None
    procedure_id: str | None
    procedure_version: str | None


_poll_validator = Draft202012Validator(
    {
        "type": "object",
        "required": ["invocations"],
        "properties": {
            "invocations": {
                "type": "array",
                "maxItems": 1,
                "items": {
                    "type": "object",
                    "required": ["id", "functionName", "args", "context"],
                    "properties": {
                        "id": {"type": "string", "maxLength": 128},
                        "functionName": {"type": "string"},
                        "context": {
                            "type": "object",
                            "required": ["environment", "runId", "procedureId", "procedureVersion"],
                            "properties": {
                                "environment": {"enum": ["sandbox", "live"]},
                                "runId": {"type": ["string", "null"]},
                                "procedureId": {"type": ["string", "null"]},
                                "procedureVersion": {"type": ["string", "null"]},
                            },
                        },
                    },
                },
            },
        },
    }
)


def parse_poll(content: bytes) -> Invocation | None:
    try:
        response = json.loads(content)
        _poll_validator.validate(response)
    except (ValueError, ValidationError) as exc:
        raise RunnerError("Runner returned an invalid poll response.") from exc

    if not response["invocations"]:
        return None
    item = response["invocations"][0]
    context = item["context"]
    return Invocation(
        item["id"],
        item["functionName"],
        item["args"],
        context["environment"],
        context["runId"],
        context["procedureId"],
        context["procedureVersion"],
    )


def encode_body(body: JsonObject) -> bytes:
    encoded = json.dumps(body, ensure_ascii=False, allow_nan=False).encode()
    if len(encoded) > MAX_BODY_BYTES:
        raise ValueError("Request exceeds the 512 KiB limit.")
    return encoded
