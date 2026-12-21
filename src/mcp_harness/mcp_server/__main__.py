"""Serve the MCP server over Streamable HTTP."""

import asyncio
import contextlib
import os
import signal
import threading
from collections.abc import Generator
from types import FrameType
from typing import Final, cast, final

import logfire
from mcp.shared.inbound import MCP_METHOD_HEADER
from starlette.datastructures import Headers
from starlette.middleware import Middleware
from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from mcp_harness import telemetry
from mcp_harness.contract import HEALTH_BODY, HEALTH_PATH
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server.settings import Settings

PORT = 8000
PATH = "/mcp"
EXPECTED_OUTCOMES: Final = (
    *(
        telemetry.Outcome(method=method, code="-32602", message=r"Task .+ not found")
        for method in ("tasks/get", "tasks/cancel")
    ),
)
"""A status read or a cancel of an unknown Task is the client's miss."""
STREAM_METHOD: Final = "events/stream"
STOP_SIGNALS: Final = (signal.SIGTERM, signal.SIGINT)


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
class _EndStreamsOnStop:
    """End the open event streams as soon as a signal stops the server.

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
            await self._app(scope, receive, send)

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


def main() -> None:
    """Configure telemetry, then serve Streamable HTTP until stopped.

    Uvicorn raises a stop signal again once it has shut down. SIGINT has its
    default action meanwhile, so it then ends the process as SIGTERM does.
    Python's own handler would only cancel the main task, whose teardown waits
    for every waiting task.
    """
    service = telemetry.Service("mcp-server", distributed_tracing=True)
    service.configure()
    settings = Settings.load(os.environ)
    server = Instance.create(result_timeout_seconds=settings.result_timeout_seconds)
    middleware = [
        Middleware(_DrainOnLifespan, service=service),
        Middleware(_AnswerHealthProbe),
        Middleware(_EndStreamsOnStop),
    ]
    logfire.info(
        "MCP server starting",
        host=settings.host,
        port=PORT,
        result_timeout_seconds=settings.result_timeout_seconds,
    )
    previous = signal.signal(signal.SIGINT, signal.SIG_DFL)
    try:
        with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
            server.run(
                transport="http",
                host=settings.host,
                port=PORT,
                path=PATH,
                middleware=middleware,
            )
    finally:
        _ = signal.signal(signal.SIGINT, previous)


if __name__ == "__main__":
    main()
