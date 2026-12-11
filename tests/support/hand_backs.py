"""MCP servers whose hand-back calls fail.

`HandBackFault` serves an app that applies the first hand-back but loses its
response, in one of three ways: `CUT` sends the response headers and then
closes the connection, `STALL` never answers, and `FAIL` drops the whole
response, so the server answers `500`. `InvalidHandBacks` answers every
hand-back with a protocol error instead of applying it.
"""

import asyncio
from enum import Enum, auto
from typing import Final, final, override

from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from mcp import MCPError
from mcp.types import INVALID_PARAMS
from mcp_types import CallToolRequestParams
from pydantic import BaseModel, TypeAdapter, ValidationError

from mcp_harness.contract import COMPLETE_TASK, FAIL_TASK
from mcp_harness.mcp_server import create_server
from tests.support.asgi import ASGIApp, Message, Receive, Scope, Send

HAND_BACK_TOOLS: Final = frozenset({COMPLETE_TASK, FAIL_TASK})


class Fault(Enum):
    CUT = auto()
    STALL = auto()
    FAIL = auto()


class RequestBody(BaseModel):
    body: bytes = b""
    more_body: bool = False


class Named(BaseModel):
    name: str = ""


class Call(BaseModel):
    method: str = ""
    params: Named | None = None


REQUEST: Final = TypeAdapter(RequestBody)
CALL: Final = TypeAdapter(Call)


class DroppedError(ConnectionError):
    """The wrapper dropped the response on purpose."""


def is_hand_back(body: bytes) -> bool:
    try:
        call = CALL.validate_json(body)
    except ValidationError:
        return False
    return (
        call.method == "tools/call"
        and call.params is not None
        and call.params.name in HAND_BACK_TOOLS
    )


async def read_body(receive: Receive) -> list[Message]:
    messages = [await receive()]
    while REQUEST.validate_python(messages[-1]).more_body:
        messages.append(await receive())
    return messages


@final
class HandBackFault:
    """An ASGI app that serves `app` and loses the first hand-back's response."""

    def __init__(self, app: ASGIApp, fault: Fault) -> None:
        self.app = app
        self.fault = fault
        self.used = False
        self.applied = asyncio.Event()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.used or scope.get("type") != "http" or scope.get("method") != "POST":
            await self.app(scope, receive, send)
            return
        messages = await read_body(receive)
        body = b"".join(REQUEST.validate_python(m).body for m in messages)
        replayed = iter(messages)

        async def replay() -> Message:
            return next(replayed, None) or await receive()

        if not is_hand_back(body):
            await self.app(scope, replay, send)
            return
        self.used = True
        await self.lose(scope, replay, send)

    async def lose(self, scope: Scope, receive: Receive, send: Send) -> None:
        async def headers_only(message: Message) -> None:
            if self.fault is Fault.CUT and message.get("type") == "http.response.start":
                await send(message)

        await self.app(scope, receive, headers_only)
        self.applied.set()
        if self.fault is Fault.STALL:
            _ = await asyncio.Event().wait()
        msg = "response dropped for test"
        raise DroppedError(msg)


@final
class InvalidHandBacks(Middleware):
    """Answer every hand-back call with a `-32602` protocol error."""

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name in HAND_BACK_TOOLS:
            raise MCPError(INVALID_PARAMS, "invalid for test")
        return await call_next(context)


def faulty_app(fault: Fault) -> HandBackFault:
    """A fresh MCP server whose first hand-back response is lost by `fault`."""
    return HandBackFault(create_server().http_app(path="/mcp"), fault)
