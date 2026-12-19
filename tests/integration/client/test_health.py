"""The client agent answers a health probe by probing the MCP server.

The MCP server is real: Streamable HTTP on a loopback port. The probe leaves no
span, no log and no error record, whatever the server answers.
"""

import asyncio
import functools
import socket
from collections.abc import Generator

import pytest
import uvicorn
from fastapi import FastAPI
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire

from mcp_harness.client import dependencies
from mcp_harness.client.api import App
from mcp_harness.contract import HEALTH_BODY, HEALTH_PATH, Session
from tests.conftest import tolerate_unclosed_push_stream
from tests.integration.client.responses import assert_unavailable
from tests.spans import error_records
from tests.support.asgi import BASE_URL, Served, serving
from tests.support.client import (
    FastPolls,
    StartTaskModel,
    instrumentation_undone,
    waits_connection_logs,
)
from tests.support.http_server import RestartableMcpServer, entry_point_app
from tests.support.unreachable import silent_health_app

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]

WAIT_SECONDS = 1.5


@pytest.fixture(autouse=True)
def traced_requests(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    with tolerate_unclosed_push_stream(), instrumentation_undone(monkeypatch):
        yield


def client_app(mcp: RestartableMcpServer) -> App[StreamableHttpTransport]:
    connect = functools.partial(Session.http, mcp.url, EventsClientExtension())
    return App(connect, mcp.url, StartTaskModel().model, attempts=1, sleep=FastPolls())


def served_by_entry_point(
    app: App[StreamableHttpTransport], monkeypatch: pytest.MonkeyPatch
) -> FastAPI:
    """The instrumented app that `App.serve` hands to uvicorn."""
    built: list[FastAPI] = []
    build = App[StreamableHttpTransport].build

    def recording_build(self: App[StreamableHttpTransport]) -> FastAPI:
        built.append(build(self))
        return built[-1]

    def run(
        _server: uvicorn.Server, _sockets: list[socket.socket] | None = None
    ) -> None:
        return None

    monkeypatch.setattr(App, "build", recording_build)
    monkeypatch.setattr("uvicorn.Server.run", run)
    app.serve("127.0.0.1", 0)
    [instrumented] = built
    return instrumented


def health_records(capfire: CaptureLogfire) -> list[str]:
    """The names of the spans and logs that mention the health route."""
    mentions = {HEALTH_PATH, f"{BASE_URL}{HEALTH_PATH}", "GET /health"}
    return [
        span.name
        for span in capfire.exporter.exported_spans
        if mentions & {span.name, *map(str, (span.attributes or {}).values())}
    ]


async def probe(served: Served) -> tuple[int, bytes]:
    response = await served.http.get("/health")
    return response.status_code, response.content


async def test_a_healthy_server_gets_200_and_no_telemetry(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with RestartableMcpServer() as mcp:
        await mcp.stop()
        await mcp.start(entry_point_app(monkeypatch))
        app = served_by_entry_point(client_app(mcp), monkeypatch)
        async with serving(app) as served:
            status, body = await probe(served)
            _ = await served.http.get("/tasks/health")
    assert (status, body) == (200, HEALTH_BODY)
    assert health_records(capfire) == []
    assert error_records(capfire) == []
    assert "GET /tasks/{task_id}" in [
        span.name for span in capfire.exporter.exported_spans
    ]


async def test_a_stopped_server_gets_503_and_no_telemetry(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with RestartableMcpServer() as mcp:
        await mcp.stop()
        await mcp.start(entry_point_app(monkeypatch))
        app = served_by_entry_point(client_app(mcp), monkeypatch)
        async with serving(app) as served:
            await mcp.stop()
            first = await served.http.get("/health")
            await mcp.start(entry_point_app(monkeypatch))
            recovered = await probe(served)
    assert_unavailable(first)
    assert recovered == (200, HEALTH_BODY)
    assert health_records(capfire) == []
    assert error_records(capfire) == []
    assert waits_connection_logs(capfire) == []


async def test_a_server_that_never_answers_gets_503_at_the_deadline(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(dependencies, "PROBE_TIMEOUT_SECONDS", 0.3)
    async with RestartableMcpServer() as mcp:
        await mcp.stop()
        await mcp.start(entry_point_app(monkeypatch))
        app = served_by_entry_point(client_app(mcp), monkeypatch)
        async with serving(app) as served:
            await mcp.stop()
            await mcp.start(silent_health_app())
            async with asyncio.timeout(WAIT_SECONDS):
                response = await served.http.get("/health")
    assert_unavailable(response)
    assert health_records(capfire) == []
    assert error_records(capfire) == []


async def test_a_health_request_with_an_empty_host_leaves_no_span(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with RestartableMcpServer() as mcp:
        await mcp.stop()
        await mcp.start(entry_point_app(monkeypatch))
        app = served_by_entry_point(client_app(mcp), monkeypatch)
        async with serving(app) as served:
            health = await served.http.get("/health", headers={"host": ""})
            other = await served.http.get("/tasks/health", headers={"host": ""})
    assert health.status_code == 200
    assert other.status_code != 200
    assert health_records(capfire) == []
    assert "GET /tasks/{task_id}" in [
        span.name for span in capfire.exporter.exported_spans
    ]
