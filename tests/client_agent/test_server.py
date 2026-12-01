"""The client agent's uvicorn server, run for real on a loopback socket."""

import asyncio
import logging
import signal
import socket
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from types import FrameType
from typing import Final

import httpx2
import pytest
import uvicorn
from fastapi import FastAPI
from logfire.testing import CaptureLogfire
from pydantic import TypeAdapter

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.server import Server
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.mcp_server import create_server
from tests.client_agent.support import (
    assert_request_span_holds_its_subscription,
    create_and_complete,
    instrumented,
)
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream

# Far longer than the test waits, so only ending the streams can pass it.
GRACEFUL_TIMEOUT: Final = 60
_ADDRESS: Final = TypeAdapter(tuple[str, int])


@asynccontextmanager
async def _running(server: Server) -> AsyncGenerator[tuple[str, asyncio.Task[None]]]:
    """Serve on a free loopback port; yield its URL and the serving task."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        host, port = _ADDRESS.validate_python(listener.getsockname())
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            yield f"http://{host}:{port}", serving
        finally:
            server.should_exit = True
            server.force_exit = True
            async with asyncio.timeout(EVENT_TIMEOUT):
                await serving


@pytest.mark.asyncio
async def test_shutdown_ends_open_streams_and_exports_their_request_spans(
    capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
) -> None:
    mcp_server = create_server()
    streams = OpenStreams()
    app = create_app(
        lambda: connect(mcp_server), mcp_server, "test", attempts=1, streams=streams
    )
    config = uvicorn.Config(
        app, log_config=None, timeout_graceful_shutdown=GRACEFUL_TIMEOUT
    )
    server = Server(config, streams)
    with tolerate_unclosed_push_stream(), instrumented(app):
        async with (
            _running(server) as (url, serving),
            connect(mcp_server) as worker,
            httpx2.AsyncClient(base_url=url, trust_env=False) as http,
            http.stream("GET", "/events") as response,
        ):
            lines = response.aiter_lines()
            task = await create_and_complete(worker, "Some text.")
            async with asyncio.timeout(EVENT_TIMEOUT):
                while await anext(lines) != f"id: {task.task_id}":
                    pass
                server.should_exit = True
                # The body ends normally; a cut connection would raise here.
                assert [line async for line in lines] == [""]
                await serving
            assert_request_span_holds_its_subscription(capfire)
    assert [r.message for r in caplog.records if r.levelno >= logging.ERROR] == []


def _app_signalled_at_startup(signum: signal.Signals) -> FastAPI:
    """An app whose process receives `signum` while it starts."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        signal.raise_signal(signum)
        yield

    return FastAPI(lifespan=lifespan)


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
def test_run_returns_after_a_signal_stops_the_server(signum: signal.Signals) -> None:
    killed: list[int] = []

    def would_kill(received: int, _frame: FrameType | None) -> None:
        # Stands in for the default SIGTERM action, which ends the process.
        killed.append(received)

    app = _app_signalled_at_startup(signum)
    config = uvicorn.Config(app, port=0, log_config=None)
    previous = signal.signal(signal.SIGTERM, would_kill)
    try:
        Server(config, OpenStreams()).run()
        assert signal.getsignal(signal.SIGTERM) is would_kill
    except KeyboardInterrupt:
        pytest.fail("the interrupt escaped Server.run")
    finally:
        _ = signal.signal(signal.SIGTERM, previous)
    assert killed == []
