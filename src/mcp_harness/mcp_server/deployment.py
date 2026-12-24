"""The HTTP app the MCP server is deployed as."""

import asyncio
import contextlib
import json
import re
import signal
import threading
from collections.abc import Generator
from types import FrameType
from typing import Final, cast, final

import logfire
from mcp.shared.inbound import MCP_METHOD_HEADER
from pydantic import JsonValue, TypeAdapter, ValidationError
from starlette.datastructures import Headers
from starlette.middleware import Middleware
from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from mcp_harness import telemetry
from mcp_harness.contract import HEALTH_BODY, HEALTH_PATH

STREAM_METHOD: Final = "events/stream"
STOP_SIGNALS: Final = (signal.SIGTERM, signal.SIGINT)
STOPPING_KEY: Final = "mcp_harness.stopping"
STOPPING_TEXT: Final = "the server is stopping"
_OBJECT: Final = TypeAdapter(dict[str, JsonValue])
_SSE_LINE_END: Final = re.compile(rb"\r\n|\r|\n")
_SSE_BOUNDARY: Final = re.compile(rb"(?>\r\n|\r|\n){2}")


@final
class _DrainOnLifespan:
    """Drain after transport shutdown, before Uvicorn replays its signal."""

    def __init__(self, app: ASGIApp, service: telemetry.Service) -> None:
        """Wrap the app and the service whose telemetry is drained."""
        self._app = app
        self._service = service

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Forward the call, flushing before a shutdown acknowledgment."""
        if cast("str", scope["type"]) != "lifespan":
            await self._app(scope, receive, send)
            return

        async def send_after_drain(message: Message) -> None:
            kind = cast("str", message["type"])
            if kind in ("lifespan.shutdown.complete", "lifespan.shutdown.failed"):
                if kind == "lifespan.shutdown.failed":
                    logfire.warn("MCP server shutdown failed")
                else:
                    logfire.info("MCP server stopped")
                await asyncio.to_thread(self._service.flush)
            await send(message)

        await self._app(scope, receive, send_after_drain)


@final
class _AnswerHealthProbe:
    """Answer the health path itself, so a probe never reaches the MCP app."""

    def __init__(self, app: ASGIApp) -> None:
        """Wrap the app that serves every other request."""
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Answer a probe with the health body and forward anything else."""
        if (
            cast("str", scope["type"]) == "http"
            and cast("str", scope["path"]) == HEALTH_PATH
        ):
            healthy = Response(HEALTH_BODY, media_type="application/json")
            await healthy(scope, receive, send)
            return
        await self._app(scope, receive, send)


@final
class _Stream:
    """One event stream's channels, which report a disconnect on a stop."""

    def __init__(self, receive: Receive, send: Send, stopping: asyncio.Event) -> None:
        """Wrap the channels of a request; `stopping` is set when the server stops."""
        self._receive = receive
        self._send = send
        self._stopping = stopping
        self._opened = asyncio.Event()

    async def receive(self) -> Message:
        """The client's next message, or a disconnect once an open stream must end."""
        receiving = asyncio.create_task(self._received())
        stopped = asyncio.create_task(self._stopped())
        either = asyncio.Event()

        def wake(_task: asyncio.Task[Message]) -> None:
            either.set()

        receiving.add_done_callback(wake)
        stopped.add_done_callback(wake)
        try:
            _ = await either.wait()
            return (receiving if receiving.done() else stopped).result()
        finally:
            _ = receiving.cancel()
            _ = stopped.cancel()

    async def send(self, message: Message) -> None:
        """Send a message, noting whether the response is left open."""
        await self._send(message)
        starts = cast("str", message["type"]) == "http.response.start"
        if starts or cast("bool", message.get("more_body", False)):
            self._opened.set()
        else:
            self._opened.clear()

    async def finish(self) -> None:
        """End the body of a response the app left open."""
        if self._opened.is_set():
            last: Message = {"type": "http.response.body", "more_body": False}
            await self._send(last)

    async def _received(self) -> Message:
        return await self._receive()

    async def _stopped(self) -> Message:
        _ = await self._opened.wait()
        _ = await self._stopping.wait()
        return {"type": "http.disconnect"}


@final
class _Call:
    """One tool call's channels, which answer a call that a stop closed first.

    On a session opened by a handshake the response is an event stream that its
    own shutdown watcher may close before the tool's answer is written. This
    wrapper owns the end of that response: it never ends before the call has an
    answer, and a stop answers with the tool error the call itself would give.
    """

    def __init__(self, receive: Receive, send: Send, stopping: asyncio.Event) -> None:
        """Wrap the channels of a request; `stopping` is set when the server stops."""
        self._receive = receive
        self._send = send
        self._stopping = stopping
        self._body = bytearray()
        self._call_id: JsonValue = None
        self._events = False
        self._answered = False
        self._pending = bytearray()

    async def receive(self) -> Message:
        """The client's next message, noting the request body."""
        message = await self._receive()
        if cast("str", message["type"]) == "http.request":
            self._body += cast("bytes", message.get("body", b""))
        return message

    async def send(self, message: Message) -> None:
        """Send a message; answer the call first when a stop ends its response."""
        kind = cast("str", message["type"])
        if kind == "http.response.start":
            headers = Headers(raw=cast("list[tuple[bytes, bytes]]", message["headers"]))
            self._events = (
                headers.get("content-type", "").startswith("text/event-stream")
                and self._noting_the_call()
            )
        elif self._events:
            await self._send_events(message)
            return
        await self._send(message)

    def _noting_the_call(self) -> bool:
        try:
            request = _OBJECT.validate_json(self._body)
        except ValidationError:
            return False
        finally:
            self._body.clear()
        if request.get("method") != "tools/call":
            return False
        self._call_id = request.get("id")
        return self._call_id is not None

    async def _send_events(self, message: Message) -> None:
        more = cast("bool", message.get("more_body", False))
        before = len(self._pending)
        self._pending += cast("bytes", message.get("body", b""))
        cut = self._complete_events(before)
        complete = bytes(self._pending[:cut])
        del self._pending[:cut]
        self._answered = self._answered or self._answers(complete)
        if more:
            await self._forward(complete, more_body=True)
            return
        tail = bytes(self._pending)
        self._pending.clear()
        self._answered = self._answered or self._answers(tail)
        if not self._answered and self._stopping.is_set():
            await self._forward(complete, more_body=True)
            await self._answer_the_stop()
            await self._forward(b"", more_body=False)
            return
        await self._forward(complete + tail, more_body=False)

    async def _forward(self, body: bytes, *, more_body: bool) -> None:
        if body or not more_body:
            event: Message = {
                "type": "http.response.body",
                "body": body,
                "more_body": more_body,
            }
            await self._send(event)

    def _complete_events(self, searched: int) -> int:
        end = 0
        for boundary in _SSE_BOUNDARY.finditer(self._pending, max(0, searched - 3)):
            end = boundary.end()
        return end

    async def _answer_the_stop(self) -> None:
        error = {
            "content": [{"type": "text", "text": STOPPING_TEXT}],
            "isError": True,
        }
        answer = {"jsonrpc": "2.0", "id": self._call_id, "result": error}
        data = f"event: message\r\ndata: {json.dumps(answer)}\r\n\r\n".encode()
        await self._forward(data, more_body=True)
        self._answered = True

    def _answers(self, events: bytes) -> bool:
        return any(
            message.get("id") == self._call_id
            and ("result" in message or "error" in message)
            for message in self._messages(_SSE_LINE_END.split(events))
        )

    @staticmethod
    def _messages(lines: list[bytes]) -> Generator[dict[str, JsonValue]]:
        for raw in lines:
            line = raw.decode(errors="replace")
            if line.startswith("data:"):
                with contextlib.suppress(ValidationError):
                    yield _OBJECT.validate_json(line.removeprefix("data:"))


@final
class _EndStreamsOnStop:
    """End the open event streams as soon as a signal stops the server.

    Every other request learns of the stop through its request scope, so that a
    plain tool call answers, on a session opened by a handshake as on one
    without, before the response transport closes it, instead of waiting out
    the graceful timeout.

    Uvicorn waits for open requests before it tells the app to shut down, and an
    event stream never finishes on its own. Left open, it would be cancelled
    when the graceful timeout expires. Every other request keeps that time.
    """

    def __init__(self, app: ASGIApp) -> None:
        """Wrap the app whose event streams are ended."""
        self._app = app
        self._stopping = asyncio.Event()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Forward the call, ending an event stream when the server stops."""
        kind = cast("str", scope["type"])
        if kind == "lifespan":
            with self._noting_signals():
                await self._app(scope, receive, send)
        elif (
            kind == "http"
            and Headers(scope=scope).get(MCP_METHOD_HEADER) == STREAM_METHOD
        ):
            stream = _Stream(receive, send, self._stopping)
            await self._app(scope, stream.receive, stream.send)
            await stream.finish()
        else:
            scope[STOPPING_KEY] = self._stopping
            call = _Call(receive, send, self._stopping)
            await self._app(scope, call.receive, call.send)

    @contextlib.contextmanager
    def _noting_signals(self) -> Generator[None]:
        """Note a stop signal, then handle it as before, until the lifespan ends.

        Uvicorn has installed its handlers by the time the lifespan starts. Only
        the main thread may replace them, and a signal without a Python handler
        keeps its default action. After a forced exit Uvicorn restores the
        process handlers before the lifespan is cancelled, and those stay.
        """
        if threading.current_thread() is not threading.main_thread():
            yield
            return
        loop = asyncio.get_running_loop()
        replaced = {
            signum: handler
            for signum in STOP_SIGNALS
            if not isinstance(handler := signal.getsignal(signum), int | None)
        }

        def note(signum: int, frame: FrameType | None) -> None:
            _ = loop.call_soon_threadsafe(self._stopping.set)
            replaced[signal.Signals(signum)](signum, frame)

        for signum in replaced:
            _ = signal.signal(signum, note)
        try:
            yield
        finally:
            for signum in [s for s in replaced if signal.getsignal(s) is note]:
                _ = signal.signal(signum, replaced[signum])


@final
class Deployment:
    """The path and the layers the MCP server is served with."""

    PATH: Final = "/mcp"

    @staticmethod
    def middleware(service: telemetry.Service) -> list[Middleware]:
        """The layers around the MCP app: drain, health answer, ending streams."""
        return [
            Middleware(_DrainOnLifespan, service=service),
            Middleware(_AnswerHealthProbe),
            Middleware(_EndStreamsOnStop),
        ]
