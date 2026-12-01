"""The client agent keeps working across an MCP server restart.

The MCP server is real: Streamable HTTP on a loopback port, stopped and started
again under the running app.
"""

import asyncio
import functools

import httpx2
import pytest
from fastapi import FastAPI
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind, StatusCode

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.connection import open_client
from mcp_harness.client_agent.listener import fetch_task
from mcp_harness.contract import (
    CREATE_TASK,
    Task,
    create_task_arguments,
    task_from_result,
)
from tests.client_agent.asgi import Served, serving
from tests.client_agent.http_server import RestartableMcpServer
from tests.client_agent.support import (
    ERROR,
    INFO,
    LOST,
    REOPENED,
    WARN,
    connection_logs,
    create_and_complete,
    logged_task_ids,
    wait_for_logs,
)
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.server_agent.helpers import logs

pytestmark = [
    pytest.mark.asyncio,
    # Client and server share this process, so Logfire sees its own context
    # arrive over HTTP and warns, as it does for unintended distributed tracing.
    pytest.mark.filterwarnings("ignore:Found propagated context:RuntimeWarning"),
    # fastmcp-events 4.2.6 leaves a stream's send side open when it fails to
    # reopen a subscription on a session that has just closed.
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


def _app(mcp: RestartableMcpServer) -> FastAPI:
    connect = functools.partial(open_client, mcp.url)
    return create_app(connect, mcp.url, "test", attempts=1)


async def _create_elsewhere(mcp: RestartableMcpServer, description: str) -> Task:
    """Create a task through a client of its own."""
    async with open_client(mcp.url) as client:
        arguments = create_task_arguments(description)
        return task_from_result(await client.call_tool(CREATE_TASK, arguments))


async def _stop_under_an_open_stream(
    mcp: RestartableMcpServer, app: Served, capfire: CaptureLogfire
) -> None:
    """Stop the server while a stream is open, which kills the events client.

    Returns once the completion listener has noticed too, so a server started
    afterwards is too late for the library to reopen the listener's stream.
    """
    async with app.events() as stream:
        await mcp.stop()
        assert await stream.rest() == ""
    await wait_for_logs(capfire, LOST, 1)


async def test_get_task_works_after_mcp_server_restart(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(_app(mcp)) as served:
            lost = await _create_elsewhere(mcp, "Before the restart.")
            await _stop_under_an_open_stream(mcp, served, capfire)
            await mcp.start()
            created = await _create_elsewhere(mcp, "After the restart.")
            found = await served.http.get(f"/tasks/{created.task_id}")
            forgotten = await served.http.get(f"/tasks/{lost.task_id}")
    assert found.status_code == 200
    assert Task.model_validate_json(found.content) == created
    assert created.status == "pending"
    assert forgotten.status_code == 404
    assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]


async def test_events_streams_completions_after_mcp_server_restart(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(_app(mcp)) as served:
            await _stop_under_an_open_stream(mcp, served, capfire)
            await mcp.start()
            async with served.events() as stream:
                async with open_client(mcp.url) as worker:
                    task = await create_and_complete(worker, "After the restart.")
                event = await stream.next_event()
    assert stream.status == 200
    assert (event["event"], event["id"]) == ("task.completed", task.task_id)
    assert Task.model_validate_json(event["data"]) == task
    assert logged_task_ids(capfire, "task result {task_id}") == [task.task_id]
    assert logs(capfire, "completion listener failed") == []


async def test_every_completion_after_an_outage_is_logged_once(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(_app(mcp)) as served:
            await _stop_under_an_open_stream(mcp, served, capfire)
            await mcp.start()
            async with open_client(mcp.url) as worker:
                # Before or after the listener resubscribes, whichever is first.
                first = await create_and_complete(worker, "Right after.")
                await wait_for_logs(capfire, "task result {task_id}", 1)
                async with served.events() as stream:
                    second = await create_and_complete(worker, "Later.")
                    event = await stream.next_event()
    assert event["id"] == second.task_id
    logged = logged_task_ids(capfire, "task result {task_id}")
    assert logged == [first.task_id, second.task_id]
    assert logs(capfire, "completion listener failed") == []


async def test_open_event_streams_end_when_the_mcp_server_stops() -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(_app(mcp)) as served:
            async with served.events() as first, served.events() as second:
                await mcp.stop()
                unread = [await first.rest(), await second.rest()]
            response = await served.http.get("/tasks/x")
    assert unread == ["", ""]
    assert response.status_code == 503


async def _get(app: Served, path: str) -> httpx2.Response:
    """GET a response that ends; an event stream that opens instead times out."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await app.http.get(path)


def _assert_unavailable(response: httpx2.Response) -> None:
    assert response.status_code == 503
    assert response.headers["content-type"] == "application/json"
    assert response.content == b'{"detail":"MCP server unavailable"}'


async def test_requests_during_outage_get_503_then_recover(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(_app(mcp)) as served:
            await _stop_under_an_open_stream(mcp, served, capfire)
            read = await _get(served, "/tasks/abc")
            followed = await _get(served, "/events")
            await mcp.start()
            async with served.events() as stream:
                recovered = stream.status
    _assert_unavailable(read)
    _assert_unavailable(followed)
    assert recovered == 200
    assert logs(capfire, "completion listener failed") == []


@pytest.mark.parametrize("path", ["/tasks/abc", "/events"])
async def test_the_request_that_discovers_the_outage_gets_503(
    path: str, capfire: CaptureLogfire
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(_app(mcp)) as served:
            await mcp.stop()
            response = await _get(served, path)
    _assert_unavailable(response)
    assert connection_logs(capfire) == [(LOST, WARN, None)]


async def test_a_restart_that_no_request_hits_keeps_the_client(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(_app(mcp)) as served:
        await mcp.stop()
        await mcp.start()
        created = await _create_elsewhere(mcp, "After the restart.")
        response = await served.http.get(f"/tasks/{created.task_id}")
    assert response.status_code == 200
    assert connection_logs(capfire) == []


async def test_an_event_stream_ends_when_reading_a_task_finds_the_server_gone(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def stop_then_fetch[TransportT: ClientTransport](
        client: Client[TransportT], task_id: str
    ) -> Task:
        await mcp.stop()
        return await fetch_task(client, task_id)

    monkeypatch.setattr("mcp_harness.client_agent.listener.fetch_task", stop_then_fetch)
    with tolerate_unclosed_push_stream():
        async with (
            RestartableMcpServer() as mcp,
            serving(_app(mcp)) as served,
            served.events() as stream,
            open_client(mcp.url) as worker,
        ):
            task = await create_and_complete(worker, "Then the server stops.")
            assert await stream.rest() == ""
            await wait_for_logs(capfire, "task result failed {task_id}", 1)
    # The task is skipped; the listener goes on to resubscribe.
    assert logged_task_ids(capfire, "task result failed {task_id}") == [task.task_id]
    assert logged_task_ids(capfire, "task result {task_id}") == []
    assert logs(capfire, "completion listener failed") == []


async def test_a_server_that_answers_with_an_http_error_gets_503_then_recovers(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(_app(mcp)) as served:
            await _stop_under_an_open_stream(mcp, served, capfire)
            await mcp.start(FastAPI())  # It has no MCP endpoint, so answers 404.
            refused = await _get(served, "/tasks/abc")
            followed = await _get(served, "/events")
            await mcp.stop()
            await mcp.start()
            recovered = await _get(served, "/tasks/abc")
    _assert_unavailable(refused)
    _assert_unavailable(followed)
    assert recovered.status_code == 404


def _is_error(span: ReadableSpan) -> bool:
    attributes = span.attributes or {}
    level = attributes.get("logfire.level_num")
    return (
        span.status.status_code is StatusCode.ERROR
        or (isinstance(level, int) and level >= ERROR)
        or any(event.name == "exception" for event in span.events)
    )


def _error_records(capfire: CaptureLogfire) -> list[str]:
    """The finished spans and logs the client agent and its MCP client record
    as errors or with an exception.

    Spans of the in-process server and the caller's request are left out: the
    test ends the second request by disconnecting, which FastAPI records.
    """
    return [
        span.name
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("logfire.span_type") != "pending_span"
        and span.kind is not SpanKind.SERVER
        and _is_error(span)
    ]


async def test_a_server_restart_leaves_no_error_level_record(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(_app(mcp)) as served:
            async with served.events() as stream:
                await mcp.stop()
                assert await stream.rest() == ""
            await wait_for_logs(capfire, LOST, 1)
            await mcp.start()
            async with served.events() as stream:
                async with open_client(mcp.url) as worker:
                    task = await create_and_complete(worker, "After the restart.")
                event = await stream.next_event()
    assert event["id"] == task.task_id
    assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]
    assert logged_task_ids(capfire, "task result {task_id}") == [task.task_id]
    assert _error_records(capfire) == []
    # The streams that the restart cut are there, as warnings.
    lost = [
        (span.attributes or {}).get("logfire.level_num")
        for span in capfire.exporter.exported_spans
        if span.name == "MCP send events/stream task.completed"
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
        and (span.attributes or {}).get("rpc.response.status_code") == "-32000"
    ]
    assert lost == [WARN, WARN]
