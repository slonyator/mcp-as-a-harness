import asyncio
import functools
import logging
import os
import signal
import socket
import sys
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Final

import httpx2
import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire

import mcp_harness
from mcp_harness.client.api import App
from mcp_harness.contract import Session
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.e2e.stack import free_port
from tests.support.client import (
    assert_request_span_holds_its_subscription,
    create_and_complete,
    instrumentation_undone,
)

SOURCE: Final = Path(mcp_harness.__file__).parent.parent
MCP_SERVER: Final = (
    "import sys;"
    "from mcp_harness.mcp_server import create_server;"
    "create_server().run(transport='http', host='127.0.0.1',"
    " port=int(sys.argv[1]), path='/mcp', show_banner=False)"
)
POLL_SECONDS: Final = 0.01
type Stop = Callable[[signal.Signals], None]
type Scenario = Callable[[str, str, Stop], Awaitable[None]]


async def wait_until_listening(port: int) -> None:
    """Wait until something accepts connections on the loopback `port`."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        while True:
            with socket.socket() as probe:
                if probe.connect_ex(("127.0.0.1", port)) == 0:
                    return
            await asyncio.sleep(POLL_SECONDS)


@asynccontextmanager
async def mcp_server_process() -> AsyncGenerator[str]:
    """Run an MCP server in a process of its own; yield its URL."""
    port = free_port()
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        MCP_SERVER,
        str(port),
        env={**os.environ, "PYTHONPATH": str(SOURCE)},
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
    )
    try:
        await wait_until_listening(port)
        yield f"http://127.0.0.1:{port}/mcp"
    finally:
        process.terminate()
        _ = await process.wait()


def serve_during(scenario: Scenario) -> None:
    """Run `App.serve` here while `scenario` drives it from a thread.

    The scenario gets the MCP server's URL, the app's URL and a function that
    sends the process a signal. A scenario that fails before it stopped the
    app stops it, so a failed test does not hang.
    """
    port = free_port()
    ready = threading.Event()
    stopped = threading.Event()
    urls: list[str] = []

    def stop(signum: signal.Signals) -> None:
        stopped.set()
        os.kill(os.getpid(), signum)

    async def drive() -> None:
        try:
            async with mcp_server_process() as mcp_url:
                urls.append(mcp_url)
                ready.set()
                await wait_until_listening(port)
                await scenario(mcp_url, f"http://127.0.0.1:{port}", stop)
        except BaseException:
            if not stopped.is_set():
                ready.set()
                stop(signal.SIGINT)
            raise

    with ThreadPoolExecutor(max_workers=1) as pool:
        driving = pool.submit(asyncio.run, drive())
        assert ready.wait(EVENT_TIMEOUT)
        [mcp_url] = urls
        connect = functools.partial(Session.http, mcp_url, EventsClientExtension())
        App(connect, mcp_url, "test", attempts=1).serve("127.0.0.1", port)
        driving.result(EVENT_TIMEOUT)


def test_shutdown_ends_open_streams_and_exports_their_request_spans(
    capfire: CaptureLogfire,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def scenario(mcp_url: str, url: str, stop: Stop) -> None:
        async with (
            Session.http(mcp_url) as worker,
            httpx2.AsyncClient(base_url=url, trust_env=False) as http,
            http.stream("GET", "/events") as response,
        ):
            lines = response.aiter_lines()
            task = await create_and_complete(worker, "Some text.")
            async with asyncio.timeout(EVENT_TIMEOUT):
                while await anext(lines) != f"id: {task.task_id}":
                    pass
                stop(signal.SIGINT)
                assert [line async for line in lines] == [""]

    with tolerate_unclosed_push_stream(), instrumentation_undone(monkeypatch):
        serve_during(scenario)
    assert_request_span_holds_its_subscription(capfire)
    assert [r.message for r in caplog.records if r.levelno >= logging.ERROR] == []
