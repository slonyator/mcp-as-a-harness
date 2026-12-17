"""MCP servers whose sessions never open, or whose requests fail or go unanswered."""

import asyncio
from collections import Counter
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from enum import Enum, auto
from typing import Final, final, override

from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from mcp import MCPError
from mcp.types import INVALID_PARAMS
from mcp_types import CallToolRequestParams
from pydantic import BaseModel, TypeAdapter, ValidationError
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from mcp_harness.contract import HEALTH_PATH
from tests.support import asgi

DOWN: Final = "down"
STALL: Final = "stall"
REJECTED: Final = "invalid for test"


@asynccontextmanager
async def refuse(server: FastMCP[None]) -> AsyncGenerator[None]:
    if server.name == DOWN:
        msg = "server down"
        raise OSError(msg)
    yield


def down_server() -> FastMCP[None]:
    """A server that refuses every session."""
    return FastMCP(DOWN, lifespan=refuse)


async def stall() -> str:
    """Never return."""
    _ = await asyncio.Event().wait()
    return "unreachable"


def stalling_app() -> Starlette:
    """A server whose one tool, `stall`, never returns."""
    server: FastMCP[None] = FastMCP("stalling")
    _ = server.tool(stall)
    return server.http_app(path="/mcp")


async def never_answer(_request: Request) -> Response:
    """Accept the request and never answer it."""
    _ = await asyncio.Event().wait()
    return Response()


def silent_app() -> Starlette:
    """A server that accepts every request on `/mcp` and never answers."""
    return Starlette(routes=[Route("/mcp", never_answer, methods=["GET", "POST"])])


def silent_health_app() -> Starlette:
    """A server that accepts `GET` on the health path and never answers it."""
    return Starlette(routes=[Route(HEALTH_PATH, never_answer, methods=["GET"])])


class Named(BaseModel):
    """The JSON-RPC method a POST names, if any."""

    method: str | None = None


@final
class ErrorResponses:
    """Answer the next `count` POSTs naming `method` with a bare HTTP 500."""

    def __init__(self, app: ASGIApp, *, method: str, count: int) -> None:
        self.app = app
        self.method = method
        self.remaining = count

    def arm(self, method: str, count: int) -> None:
        """Answer the next `count` POSTs naming `method` with a bare HTTP 500."""
        self.method = method
        self.remaining = count

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        match scope:
            case {"type": "http", "method": "POST"}:
                pass
            case _:
                await self.app(scope, receive, send)
                return
        body = await Request(scope, receive).body()
        if self.remaining and Named.model_validate_json(body).method == self.method:
            self.remaining -= 1
            await Response(status_code=500)(scope, receive, send)
            return
        replayed = False

        async def replay() -> Message:
            nonlocal replayed
            if replayed:
                return await receive()
            replayed = True
            return {"type": "http.request", "body": body, "more_body": False}

        await self.app(scope, replay, send)


def error_responses(app: Starlette, method: str, *, count: int) -> Starlette:
    """`app`, but the next `count` POSTs naming `method` get a bare HTTP 500.

    The MCP SDK turns that 500 into a -32603 "Server returned an error
    response" on a client that stays connected.
    """
    app.add_middleware(ErrorResponses, method=method, count=count)
    return app


@final
class Refusing(Middleware):
    """Refuse tool calls with a `ToolError`: all of them, or only the first `times`."""

    def __init__(self, times: int | None = None) -> None:
        self.times = times
        self.refused = 0

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if self.times is None or self.refused < self.times:
            self.refused += 1
            msg = "refused"
            raise ToolError(msg)
        return await call_next(context)


@final
class Rejecting(Middleware):
    """Answer requests with a `-32602` protocol error instead of serving them.

    Every request naming `method` is rejected; with `tools`, only the calls of
    those tools are, and `method` is `tools/call`.
    """

    def __init__(self, method: str, tools: frozenset[str] | None = None) -> None:
        self.method = method
        self.tools = tools

    @override
    async def on_message[MessageT, ResultT](
        self,
        context: MiddlewareContext[MessageT],
        call_next: CallNext[MessageT, ResultT],
    ) -> ResultT:
        if context.method == self.method and self.tools is None:
            raise MCPError(INVALID_PARAMS, REJECTED)
        return await call_next(context)

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if self.tools is not None and context.message.name in self.tools:
            raise MCPError(INVALID_PARAMS, REJECTED)
        return await call_next(context)


@final
class Unanswered(Middleware):
    """Hold chosen MCP methods without answering, and count every request seen.

    `hold` starts holding the next `count` requests naming `method`, or every one
    when `count` is None; `release` stops holding them. `held` is set once a
    request is held.
    """

    def __init__(self) -> None:
        self.seen: Counter[str] = Counter()
        self._held: dict[str, int | None] = {}
        self._gate = asyncio.Event()
        self.held = asyncio.Event()

    def hold(self, method: str, count: int | None = None) -> None:
        """Hold the next `count` requests naming `method`, or all of them."""
        self._held[method] = count
        self._gate.clear()

    def release(self) -> None:
        """Answer every request again, the held ones too."""
        self._held.clear()
        self._gate.set()

    @override
    async def on_message[MessageT, ResultT](
        self,
        context: MiddlewareContext[MessageT],
        call_next: CallNext[MessageT, ResultT],
    ) -> ResultT:
        method = context.method or ""
        self.seen[method] += 1
        if method in self._held:
            self.held.set()
            remaining = self._held[method]
            if remaining is None:
                _ = await self._gate.wait()
            elif remaining > 0:
                self._held[method] = remaining - 1
                _ = await self._gate.wait()
        return await call_next(context)


class Fault(Enum):
    CUT = auto()
    STALL = auto()
    FAIL = auto()


class BodyChunk(BaseModel):
    body: bytes = b""
    more_body: bool = False


class ToolParams(BaseModel):
    name: str = ""


class ToolCall(BaseModel):
    method: str = ""
    params: ToolParams | None = None


REQUEST_BODY: Final = TypeAdapter(BodyChunk)
TOOL_CALL: Final = TypeAdapter(ToolCall)


class DroppedResponseError(ConnectionError):
    """The wrapper dropped the response on purpose."""


def names_tool(body: bytes, tools: frozenset[str]) -> bool:
    try:
        call = TOOL_CALL.validate_json(body)
    except ValidationError:
        return False
    return (
        call.method == "tools/call"
        and call.params is not None
        and call.params.name in tools
    )


async def read_body(receive: asgi.Receive) -> list[asgi.Message]:
    messages = [await receive()]
    while REQUEST_BODY.validate_python(messages[-1]).more_body:
        messages.append(await receive())
    return messages


@final
class ToolFault:
    """An ASGI app that serves `app` and loses the first `tools` call's response.

    `CUT` sends the response headers and then closes the connection, `STALL`
    never answers, and `FAIL` drops the whole response, so the server answers
    `500`. The call itself is applied first.
    """

    def __init__(self, app: asgi.ASGIApp, fault: Fault, tools: frozenset[str]) -> None:
        self.app = app
        self.fault = fault
        self.tools = tools
        self.used = False

    async def __call__(
        self, scope: asgi.Scope, receive: asgi.Receive, send: asgi.Send
    ) -> None:
        if self.used or scope.get("type") != "http" or scope.get("method") != "POST":
            await self.app(scope, receive, send)
            return
        messages = await read_body(receive)
        body = b"".join(REQUEST_BODY.validate_python(m).body for m in messages)
        replayed = iter(messages)

        async def replay() -> asgi.Message:
            return next(replayed, None) or await receive()

        if not names_tool(body, self.tools):
            await self.app(scope, replay, send)
            return
        self.used = True
        await self.lose(scope, replay, send)

    async def lose(
        self, scope: asgi.Scope, receive: asgi.Receive, send: asgi.Send
    ) -> None:
        async def headers_only(message: asgi.Message) -> None:
            if self.fault is Fault.CUT and message.get("type") == "http.response.start":
                await send(message)

        await self.app(scope, receive, headers_only)
        if self.fault is Fault.STALL:
            _ = await asyncio.Event().wait()
        msg = "response dropped for test"
        raise DroppedResponseError(msg)
