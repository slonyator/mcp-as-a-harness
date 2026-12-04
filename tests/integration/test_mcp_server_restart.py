"""The client agent keeps working across an MCP server restart.

The MCP server is real: Streamable HTTP on a loopback port, stopped and started
again under the running app.

Client and server share this process, so Logfire sees its own context arrive
over HTTP and warns, as it does for unintended distributed tracing; the tests
ignore that warning. fastmcp-events 4.2.6 also leaves a stream's send side open
when it fails to reopen a subscription on a session that has just closed.
"""

import asyncio
import functools
from typing import Final, final, override

import httpx2
import pytest
from fastapi import FastAPI
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from mcp_types import CallToolRequestParams
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode
from pydantic import TypeAdapter

from mcp_harness.client.api import App
from mcp_harness.client.tasks import Receipt
from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    Session,
    Task,
    create_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import logs
from tests.support.asgi import Served, serving
from tests.support.client import (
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
from tests.support.http_server import RestartableMcpServer

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings("ignore:Found propagated context:RuntimeWarning"),
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]


RESPONSE_CODE: Final = "rpc.response.status_code"
SERVER_GONE: Final = "-32000"
SERVER_CANCELLED: Final = "-32603"
SUBMISSION: Final = TypeAdapter(Receipt)


def app_for(mcp: RestartableMcpServer) -> FastAPI:
    connect = functools.partial(Session.http, mcp.url, EventsClientExtension())
    return App(connect, mcp.url, "test", attempts=1).build()


async def create_elsewhere(mcp: RestartableMcpServer, description: str) -> Task:
    """Create a task through a client of its own."""
    async with Session.http(mcp.url) as client:
        arguments = create_task_arguments(description)
        return task_from_result(await client.call_tool(CREATE_TASK, arguments))


async def stop_under_an_open_stream(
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


async def test_get_task_works_after_mcp_server_restart(capfire: CaptureLogfire) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            lost = await create_elsewhere(mcp, "Before the restart.")
            await stop_under_an_open_stream(mcp, served, capfire)
            await mcp.start()
            created = await create_elsewhere(mcp, "After the restart.")
            found = await served.http.get(f"/tasks/{created.task_id}")
            forgotten = await served.http.get(f"/tasks/{lost.task_id}")
    assert found.status_code == 200
    assert Task.model_validate_json(found.content) == created
    assert created.status == "pending"
    assert forgotten.status_code == 404
    assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]


async def test_every_completion_after_an_outage_is_logged_once(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            await stop_under_an_open_stream(mcp, served, capfire)
            await mcp.start()
            async with Session.http(mcp.url) as worker:
                first = await create_and_complete(worker, "Right after.")
                await wait_for_logs(capfire, "task result {task_id}", 1)
                async with served.events(graceful=True) as stream:
                    second = await create_and_complete(worker, "Later.")
                    event = await stream.next_event()
    assert event["id"] == second.task_id
    logged = logged_task_ids(capfire, "task result {task_id}")
    assert logged == [first.task_id, second.task_id]
    assert logs(capfire, "completion listener failed") == []


async def test_open_event_streams_end_when_the_mcp_server_stops() -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            async with served.events() as first, served.events() as second:
                await mcp.stop()
                unread = [await first.rest(), await second.rest()]
            response = await served.http.get("/tasks/x")
    assert unread == ["", ""]
    assert response.status_code == 503


async def get(app: Served, path: str) -> httpx2.Response:
    """GET a response that ends; an event stream that opens instead times out."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await app.http.get(path)


def assert_unavailable(response: httpx2.Response) -> None:
    assert response.status_code == 503
    assert response.headers["content-type"] == "application/json"
    assert response.content == b'{"detail":"MCP server unavailable"}'


async def test_requests_during_outage_get_503_then_recover(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            await stop_under_an_open_stream(mcp, served, capfire)
            read = await get(served, "/tasks/abc")
            followed = await get(served, "/events")
            await mcp.start()
            async with served.events(graceful=True) as stream:
                recovered = stream.status
    assert_unavailable(read)
    assert_unavailable(followed)
    assert recovered == 200
    assert logs(capfire, "completion listener failed") == []


@pytest.mark.parametrize("path", ["/tasks/abc", "/events"])
async def test_the_request_that_discovers_the_outage_gets_503(
    path: str, capfire: CaptureLogfire
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            await mcp.stop()
            response = await get(served, path)
    assert_unavailable(response)
    assert connection_logs(capfire) == [(LOST, WARN, None)]


async def test_a_restart_that_no_request_hits_keeps_the_client(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        await mcp.stop()
        await mcp.start()
        created = await create_elsewhere(mcp, "After the restart.")
        response = await served.http.get(f"/tasks/{created.task_id}")
    assert response.status_code == 200
    assert connection_logs(capfire) == []


@final
class HoldGetTask(Middleware):
    """Server middleware that never answers get_task, and says when it is asked."""

    def __init__(self) -> None:
        self.asked = asyncio.Event()

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name == GET_TASK:
            self.asked.set()
            _ = await asyncio.Event().wait()
        return await call_next(context)


async def test_an_event_stream_ends_when_reading_a_task_finds_the_server_gone(
    capfire: CaptureLogfire,
) -> None:
    holding = HoldGetTask()
    server = create_server()
    server.add_middleware(holding)
    with tolerate_unclosed_push_stream():
        async with (
            RestartableMcpServer() as mcp,
            serving(app_for(mcp)) as served,
            served.events(graceful=True) as stream,
            Session.http(mcp.url) as worker,
        ):
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            task = await create_and_complete(worker, "Then the server stops.")
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await holding.asked.wait()
            await mcp.stop()
            assert await stream.rest() == ""
            await wait_for_logs(capfire, "task result failed {task_id}", 1)
    assert logged_task_ids(capfire, "task result failed {task_id}") == [task.task_id]
    assert logged_task_ids(capfire, "task result {task_id}") == []
    assert logs(capfire, "completion listener failed") == []
    [code] = failed_get_task_codes(capfire)
    assert code in {SERVER_GONE, SERVER_CANCELLED}


async def test_a_server_that_answers_with_an_http_error_gets_503_then_recovers(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            await stop_under_an_open_stream(mcp, served, capfire)
            await mcp.start(FastAPI())
            refused = await get(served, "/tasks/abc")
            followed = await get(served, "/events")
            await mcp.stop()
            await mcp.start()
            recovered = await get(served, "/tasks/abc")
    assert_unavailable(refused)
    assert_unavailable(followed)
    assert recovered.status_code == 404


def is_error(span: ReadableSpan) -> bool:
    attributes = span.attributes or {}
    level = attributes.get("logfire.level_num")
    return (
        span.status.status_code is StatusCode.ERROR
        or (isinstance(level, int) and level >= ERROR)
        or any(event.name == "exception" for event in span.events)
    )


def error_records(capfire: CaptureLogfire) -> list[str]:
    """The finished spans and logs the client agent and its MCP client record
    as errors or with an exception.

    """
    return [
        span.name
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("logfire.span_type") != "pending_span"
        and is_error(span)
    ]


async def test_a_server_restart_leaves_no_error_level_record(
    capfire: CaptureLogfire,
) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            async with served.events() as stream:
                await mcp.stop()
                assert await stream.rest() == ""
            await wait_for_logs(capfire, LOST, 1)
            await mcp.start()
            await wait_for_logs(capfire, REOPENED, 1)
            async with served.events(graceful=True) as stream:
                async with Session.http(mcp.url) as worker:
                    task = await create_and_complete(worker, "After the restart.")
                event = await stream.next_event()
    assert stream.status == 200
    assert (event["event"], event["id"]) == ("task.completed", task.task_id)
    assert Task.model_validate_json(event["data"]) == task
    assert connection_logs(capfire) == [(LOST, WARN, None), (REOPENED, INFO, 1)]
    assert logged_task_ids(capfire, "task result {task_id}") == [task.task_id]
    assert logs(capfire, "completion listener failed") == []
    assert error_records(capfire) == []
    lost = [
        (span.attributes or {}).get("logfire.level_num")
        for span in capfire.exporter.exported_spans
        if span.name == "MCP send events/stream task.completed"
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
        and ((span.attributes or {}).get("rpc.response.status_code") == "-32000")
    ]
    assert lost == [WARN, WARN]


def failed_get_task_codes(capfire: CaptureLogfire) -> list[str | None]:
    """The response codes of the finished `get_task` calls that ended as errors.

    A read that is in flight when the server goes ends in one of two ways, by
    which of two things the server's shutdown does first: it closes the
    connection (`SERVER_GONE`), or it cancels the held request, which the
    server answers with an internal error (`SERVER_CANCELLED`) before the
    connection closes. Both are the server gone, and the call is an error
    either way.
    """
    return [
        str((span.attributes or {}).get(RESPONSE_CODE))
        for span in capfire.exporter.exported_spans
        if span.name == "tools/call get_task"
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
        and is_error(span)
    ]


async def test_a_post_during_an_outage_gets_503(capfire: CaptureLogfire) -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            await mcp.stop()
            async with asyncio.timeout(EVENT_TIMEOUT):
                response = await served.post_task({"text": "During the outage."})
    assert_unavailable(response)
    assert not [
        span
        for span in capfire.exporter.exported_spans
        if span.name.startswith("POST /tasks")
        and any(event.name == "exception" for event in span.events)
    ]


async def test_a_post_after_an_outage_creates_a_task() -> None:
    with tolerate_unclosed_push_stream():
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            await mcp.stop()
            async with asyncio.timeout(EVENT_TIMEOUT):
                during = await served.post_task({"text": "During the outage."})
            await mcp.start()
            created = [
                await served.post_task({"text": "After the outage."}),
                await served.post_task({"text": "Once more."}),
            ]
            found = [
                await served.http.get(
                    f"/tasks/{SUBMISSION.validate_json(response.content).task_id}"
                )
                for response in created
            ]
    assert_unavailable(during)
    assert [response.status_code for response in created] == [201, 201]
    assert [response.status_code for response in found] == [200, 200]


async def test_a_post_after_an_idle_restart_creates_a_task(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        await mcp.stop()
        await mcp.start()
        response = await served.post_task({"text": "After the restart."})
    assert response.status_code == 201
    assert connection_logs(capfire) == []
