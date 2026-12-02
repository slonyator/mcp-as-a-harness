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
from fastmcp.client.transports import FastMCPTransport
from logfire.testing import CaptureLogfire
from pydantic import TypeAdapter

from mcp_harness.client_agent.api import CompletionWiring, create_app
from mcp_harness.client_agent.completions import Completions
from mcp_harness.client_agent.server import Server
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.support.client_agent import (
    assert_request_span_holds_its_subscription,
    create_and_complete,
    instrumented,
)

GRACEFUL_TIMEOUT: Final = 60
ADDRESS: Final = TypeAdapter(tuple[str, int])


@asynccontextmanager
async def running(server: Server) -> AsyncGenerator[tuple[str, asyncio.Task[None]]]:
    """Serve on a free loopback port; yield its URL and the serving task."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        host, port = ADDRESS.validate_python(listener.getsockname())
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            yield (f"http://{host}:{port}", serving)
        finally:
            server.should_exit = True
            server.force_exit = True
            async with asyncio.timeout(EVENT_TIMEOUT):
                await serving


def app_signalled_at_startup(signum: signal.Signals) -> FastAPI:
    """An app whose process receives `signum` while it starts."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
        signal.raise_signal(signum)
        yield

    return FastAPI(lifespan=lifespan)


class TestShutdown:
    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_shutdown_ends_open_streams_and_exports_their_request_spans(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        mcp_server = create_server()
        completions = Completions()
        app = create_app(
            lambda: connect(mcp_server),
            mcp_server,
            "test",
            attempts=1,
            wiring=CompletionWiring[FastMCPTransport](completions),
        )
        config = uvicorn.Config(
            app, log_config=None, timeout_graceful_shutdown=GRACEFUL_TIMEOUT
        )
        server = Server(config, completions)
        with tolerate_unclosed_push_stream(), instrumented(app):
            async with (
                running(server) as (url, serving),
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
                    assert [line async for line in lines] == [""]
                    await serving
                assert_request_span_holds_its_subscription(capfire)
        assert [r.message for r in caplog.records if r.levelno >= logging.ERROR] == []


class TestRun:
    @pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
    def test_run_returns_after_a_signal_stops_the_server(
        self, signum: signal.Signals
    ) -> None:
        killed: list[int] = []

        def would_kill(received: int, _frame: FrameType | None) -> None:
            killed.append(received)

        app = app_signalled_at_startup(signum)
        config = uvicorn.Config(app, port=0, log_config=None)
        previous = signal.signal(signal.SIGTERM, would_kill)
        try:
            Server(config, Completions()).run()
            assert signal.getsignal(signal.SIGTERM) is would_kill
        except KeyboardInterrupt:
            pytest.fail("the interrupt escaped Server.run")
        finally:
            _ = signal.signal(signal.SIGTERM, previous)
        assert killed == []
