"""The HTTP app the MCP server is deployed as."""

import asyncio
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress

import httpx2
import pytest
from fastmcp import FastMCP
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from starlette.applications import Starlette

from mcp_harness import telemetry
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server.deployment import Deployment
from tests.conftest import EVENT_TIMEOUT
from tests.spans import finished, logs
from tests.support.asgi import ASGIApp, Message


def service() -> telemetry.Service:
    return telemetry.Service("mcp-server", distributed_tracing=True)


async def probe(app: ASGIApp) -> httpx2.Response:
    transport = httpx2.ASGITransport(app=app)
    async with httpx2.AsyncClient(
        transport=transport, base_url="http://mcp", timeout=EVENT_TIMEOUT
    ) as http:
        return await http.get("/health")


async def stop_flushing_first(
    app: ASGIApp, monkeypatch: pytest.MonkeyPatch
) -> tuple[list[Message], list[Message]]:
    loop = asyncio.get_running_loop()
    flushing = asyncio.Event()
    release = threading.Event()
    forwarded: list[Message] = []

    def force_flush() -> bool:
        _ = loop.call_soon_threadsafe(flushing.set)
        return release.wait(EVENT_TIMEOUT)

    incoming: asyncio.Queue[Message] = asyncio.Queue()
    started = asyncio.Event()

    async def send(message: Message) -> None:
        forwarded.append(message)
        if message["type"] == "lifespan.startup.complete":
            started.set()

    monkeypatch.setattr("logfire.force_flush", force_flush)
    running = asyncio.ensure_future(app({"type": "lifespan"}, incoming.get, send))
    await incoming.put({"type": "lifespan.startup"})
    async with asyncio.timeout(EVENT_TIMEOUT):
        _ = await started.wait()
    await incoming.put({"type": "lifespan.shutdown"})
    try:
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await flushing.wait()
        before_release = forwarded.copy()
    finally:
        release.set()
        with suppress(RuntimeError):
            await asyncio.wait_for(running, EVENT_TIMEOUT)
    return before_release, forwarded


def layered(server: FastMCP[None]) -> Starlette:
    return server.http_app(
        path=Deployment.PATH, middleware=Deployment.middleware(service())
    )


def own_attributes(record: ReadableSpan) -> list[str]:
    return [
        name
        for name in dict(record.attributes or {})
        if not name.startswith(("code.", "logfire."))
    ]


class TestMiddleware:
    @pytest.mark.asyncio
    async def test_answers_a_health_probe_itself(self, capfire: CaptureLogfire) -> None:
        answer = await probe(layered(Instance.create()))
        assert answer.status_code == httpx2.codes.OK
        assert answer.headers["content-type"] == "application/json"
        assert answer.content == b'{"status":"ok"}'
        assert [
            span.name for span in finished(capfire, "") if "health" in span.name
        ] == []

    @pytest.mark.asyncio
    async def test_flushes_telemetry_before_the_shutdown_acknowledgment(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        app = layered(Instance.create())
        before, forwarded = await stop_flushing_first(app, monkeypatch)
        assert [message["type"] for message in before] == ["lifespan.startup.complete"]
        assert forwarded[-1]["type"] == "lifespan.shutdown.complete"
        [stop] = logs(capfire, "MCP server stopped")
        assert (stop.attributes or {})["logfire.level_num"] == 9
        assert own_attributes(stop) == []

    @pytest.mark.asyncio
    async def test_flushes_before_acknowledging_a_failed_shutdown(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        @asynccontextmanager
        async def failing(_server: FastMCP[None]) -> AsyncGenerator[None]:
            yield
            msg = "teardown-marker"
            raise RuntimeError(msg)

        app = layered(FastMCP("failing", lifespan=failing))
        before, forwarded = await stop_flushing_first(app, monkeypatch)
        assert [message["type"] for message in before] == ["lifespan.startup.complete"]
        assert forwarded[-1]["type"] == "lifespan.shutdown.failed"
        [stop] = logs(capfire, "MCP server shutdown failed")
        assert (stop.attributes or {})["logfire.level_num"] == 13
        assert own_attributes(stop) == []
        assert [
            span.name
            for span in finished(capfire, "")
            if "teardown-marker" in f"{span.name} {dict(span.attributes or {})}"
        ] == []
