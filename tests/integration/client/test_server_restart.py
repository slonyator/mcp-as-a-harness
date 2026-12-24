"""The client agent keeps working across an MCP server restart.

The MCP server is real: Streamable HTTP on a loopback port, stopped and started
again under the running app.
"""

import asyncio
import functools
import time
from collections.abc import Generator
from typing import Final
from urllib.parse import urlparse

import httpx2
import logfire
import pytest
from fastapi import FastAPI
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind, StatusCode
from pydantic import TypeAdapter

from mcp_harness import telemetry
from mcp_harness.client import gateway
from mcp_harness.client.api import App
from mcp_harness.client.gateway import LOST_TASK, ServerError, Snapshot
from mcp_harness.client.routes import Receipt
from mcp_harness.contract import ANALYZE_TEXT, Session, WorkerRole
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server import __main__ as server_entry
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.integration.client.responses import (
    WAIT_SPAN,
    assert_unavailable,
    frame_of,
)
from tests.spans import (
    descends_from,
    error_records,
    exception_types,
    finished,
    is_error,
    logs,
    scope_name,
    span_context,
)
from tests.support.asgi import Served, serving
from tests.support.client import (
    ENDING_TYPES,
    ENDINGS,
    ENDINGS_SPAN,
    LOST,
    REOPEN_POLL,
    REOPENED,
    WARN,
    FastPolls,
    ScriptedStart,
    http_health,
    instrumentation_undone,
    logged_task_ids,
    reopened_streams,
    stream_opens,
    wait_for_client_loss,
    wait_for_logs,
)
from tests.support.following import (
    CANCEL,
    FAILED_LOG,
    GET,
    LOST_LOG,
    Rig,
    agent_run_errors,
    post,
    post_created,
    release_agent,
    rig,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.tasks import RejectTaskReads, hand_back_when_waiting
from tests.support.unreachable import silent_app

pytestmark = [
    pytest.mark.asyncio,
]

RESULT_LOG: Final = "task result {task_id}"
_GIVEN_UP_LOG: Final = "task given up {task_id}"
UNHEARD_LOG: Final = "task endings unheard {event_type}"
GAP_LOG: Final = "event stream has a gap {event_type}"
STREAM_CLOSED: Final = "-32000"
WOKEN_LOG: Final = "task woken {task_id}"
FOLLOWED: Final = "task endings followed {event_type}"
SUBMISSION: Final = TypeAdapter(Receipt)
CREATED_LOG: Final = "task created {task_id}"
STATUS_READ: Final = "MCP send tasks/get"
RECEIVED: Final = "event received {event_type} {task_id}"


@pytest.fixture(autouse=True)
def traced_requests(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    """Trace every app's requests as `__main__` does, undone after the test."""
    with tolerate_unclosed_push_stream(), instrumentation_undone(monkeypatch):
        yield


def app_for(mcp: RestartableMcpServer, polls: FastPolls | None = None) -> FastAPI:
    connect = functools.partial(Session.http, mcp.url, EventsClientExtension())
    app = App(
        connect,
        http_health(mcp.url),
        ScriptedStart().model,
        attempts=1,
        sleep=polls or FastPolls(),
    ).build()
    _ = logfire.instrument_fastapi(app)
    return app


async def completed_and_followed(
    mcp: RestartableMcpServer, served: Served, capfire: CaptureLogfire, text: str
) -> str:
    """Start a Task, hand its result back and wait until the wait logged it."""
    task_id = await post(served, text)
    async with Session.http(mcp.url, WorkerRole()) as worker:
        await hand_back_when_waiting(worker, capfire, task_id)
    await wait_for_logs(capfire, RESULT_LOG, 1)
    return task_id


async def get(app: Served, path: str) -> httpx2.Response:
    """GET a response that ends; an event stream that opens instead times out."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await app.http.get(path)


def status_reads(capfire: CaptureLogfire) -> list[str]:
    return [
        span.name
        for span in capfire.exporter.exported_spans
        if span.name == STATUS_READ
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]


async def test_a_read_after_the_server_stopped_gets_503(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        task_id = await completed_and_followed(mcp, served, capfire, "Then stop.")
        await mcp.stop()
        before = len(status_reads(capfire))
        response = await get(served, f"/tasks/{task_id}")
    assert_unavailable(response)
    assert len(status_reads(capfire)) == before + 1
    assert error_records(capfire) == []


async def test_a_post_after_an_outage_creates_a_task(
    capfire: CaptureLogfire,
) -> None:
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
    assert [Snapshot.model_validate_json(r.content).status for r in found] == [
        "working",
        "working",
    ]
    assert error_records(capfire) == []


async def test_an_idle_restart_keeps_waking_tasks(capfire: CaptureLogfire) -> None:
    polls = FastPolls()
    async with (
        RestartableMcpServer() as mcp,
        serving(app_for(mcp, polls)) as served,
        served.events(graceful=True) as stream,
    ):
        await wait_for_logs(capfire, FOLLOWED, ENDINGS)
        opened = stream_opens(capfire)
        await mcp.stop()
        await mcp.start()
        await reopened_streams(capfire, opened)
        polls.arm()
        task_id = await post(served)
        await polls.entered()
        async with Session.http(mcp.url, WorkerRole()) as worker:
            await hand_back_when_waiting(worker, capfire, task_id)
        event = await stream.next_event()
        polls.release()
    assert event["event"] == "task.completed"
    assert event["id"] == task_id
    assert logged_task_ids(capfire, RESULT_LOG) == [task_id]
    assert sorted(
        str((log.attributes or {}).get("event_type")) for log in logs(capfire, GAP_LOG)
    ) == sorted(ENDING_TYPES)
    assert sorted(
        span.name
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("error.type") == STREAM_CLOSED
    ) == sorted(f"MCP send events/stream {event_type}" for event_type in ENDING_TYPES)
    assert [
        (log.attributes or {}).get("event_type") for log in logs(capfire, WOKEN_LOG)
    ] == ["work.completed"]
    assert logged_task_ids(capfire, CREATED_LOG) == [task_id]
    assert [
        span
        for span in logs(capfire, WAIT_SPAN)
        if (span.attributes or {}).get("task_id") == task_id
    ]
    assert {
        str((log.attributes or {}).get("logfire.level_num"))
        for log in logs(capfire, GAP_LOG)
    } == {str(WARN)}
    assert {
        str((span.attributes or {}).get("logfire.level_num"))
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("error.type") == STREAM_CLOSED
    } == {str(WARN)}
    assert error_records(capfire) == []


async def every_ending_unheard(capfire: CaptureLogfire) -> None:
    """Wait until each ending type has been logged unheard."""
    for _ in range(int(EVENT_TIMEOUT / REOPEN_POLL)):
        heard = {
            str((log.attributes or {}).get("event_type"))
            for log in logs(capfire, UNHEARD_LOG)
        }
        if heard == set(ENDING_TYPES):
            return
        await asyncio.sleep(REOPEN_POLL)
    msg = "an ending type was never logged unheard"
    raise AssertionError(msg)


async def test_an_exhausted_session_follows_again_and_wakes_a_new_task(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gateway, "RETRY_INTERVAL_SECONDS", 0.05)
    polls = FastPolls()
    async with (
        RestartableMcpServer() as mcp,
        serving(app_for(mcp, polls)) as served,
        served.events(graceful=True) as stream,
    ):
        await wait_for_logs(capfire, FOLLOWED, ENDINGS)
        opened = stream_opens(capfire)
        await mcp.stop()
        await every_ending_unheard(capfire)
        await mcp.start()
        await reopened_streams(capfire, opened)
        polls.arm()
        task_id = await post(served)
        await polls.entered()
        async with Session.http(mcp.url, WorkerRole()) as worker:
            await hand_back_when_waiting(worker, capfire, task_id)
        event = await stream.next_event()
        polls.release()
    assert event["event"] == "task.completed"
    assert event["id"] == task_id
    assert [
        (log.attributes or {}).get("event_type") for log in logs(capfire, WOKEN_LOG)
    ] == ["work.completed"]


async def test_a_server_that_answers_404_to_a_status_read_gets_503_then_recovers(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        task_id = await completed_and_followed(mcp, served, capfire, "Then 404.")
        await mcp.stop()
        await mcp.start(FastAPI())
        refused = await get(served, f"/tasks/{task_id}")
        await mcp.stop()
        await mcp.start()
        recovered = await get(served, f"/tasks/{task_id}")
    assert_unavailable(refused)
    assert recovered.status_code == 404


def not_found_spans(capfire: CaptureLogfire) -> list[ReadableSpan]:
    """The finished spans of a status read that answered -32602."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("mcp.method.name") == "tasks/get"
        and (span.attributes or {}).get("rpc.response.status_code") == "-32602"
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]


async def test_a_task_the_restarted_server_forgot_is_not_found_without_error(
    capfire: CaptureLogfire,
) -> None:
    with telemetry.ExpectedOutcomes(server_entry.EXPECTED_OUTCOMES):
        async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
            task_id = await completed_and_followed(mcp, served, capfire, "Forgotten.")
            await mcp.stop()
            await mcp.start()
            response = await get(served, f"/tasks/{task_id}")
    spans = not_found_spans(capfire)
    assert response.status_code == 404
    assert error_records(capfire) == []
    assert {span.kind for span in spans} == {SpanKind.SERVER, SpanKind.CLIENT}
    assert len(spans) == 3
    assert [
        ((span.attributes or {}).get("logfire.level_num"), is_error(span))
        for span in spans
    ] == [(WARN, False)] * 3


async def test_another_invalid_params_error_on_a_status_read_stays_an_error(
    capfire: CaptureLogfire,
) -> None:
    rejecting = RejectTaskReads()
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    server.add_middleware(rejecting)
    with telemetry.ExpectedOutcomes(server_entry.EXPECTED_OUTCOMES):
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            async with serving(app_for(mcp)) as served:
                task_id = await completed_and_followed(
                    mcp, served, capfire, "Rejected."
                )
                rejecting.armed = True
                with pytest.raises(ServerError, match="bad params for test"):
                    _ = await get(served, f"/tasks/{task_id}")
    spans = not_found_spans(capfire)
    assert len(spans) == 3
    assert all(is_error(span) for span in spans)


def sent(capfire: CaptureLogfire, method: str) -> int:
    return len(
        [
            span
            for span in capfire.exporter.exported_spans
            if span.name == f"MCP send {method}"
            and (span.attributes or {}).get("logfire.span_type") != "pending_span"
        ]
    )


async def test_a_restart_with_a_waiting_task_fails_it_without_error(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        r.polls.arm()
        task_id = await post_created(r, capfire)
        await r.polls.entered()
        await r.mcp.stop()
        r.polls.release()
        await wait_for_client_loss(capfire)
        await r.mcp.start()
        event = await stream.next_event()
        read = await get(r.served, f"/tasks/{task_id}")
        r.gate.set()
        again = await post(r.served)
        completed = await stream.next_event()
    [wait] = [
        span
        for span in logs(capfire, WAIT_SPAN)
        if (span.attributes or {}).get("task_id") == task_id
    ]
    owners = [wait, *logs(capfire, ENDINGS_SPAN)]
    reopened = [
        span
        for span in finished(capfire, "MCP connection reopened")
        if any(descends_from(capfire, span, owner) for owner in owners)
    ]
    under_the_wait = [
        span.name
        for span in capfire.exporter.exported_spans
        if span.name in {_GIVEN_UP_LOG, FAILED_LOG}
        and (span.attributes or {}).get("task_id", task_id) == task_id
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
        and span.parent is not None
        and span.parent.span_id == span_context(wait).span_id
    ]
    assert frame_of(event) == Snapshot(
        task_id=task_id, status="failed", error=LOST_TASK
    )
    assert event["event"] == "task.failed"
    assert read.status_code == 404
    assert (completed["event"], completed["id"]) == ("task.completed", again)
    assert under_the_wait == [_GIVEN_UP_LOG, FAILED_LOG]
    assert len(reopened) == 1
    assert error_records(capfire) == []


async def test_a_task_forgotten_between_polls_fails_without_error(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await post_created(r, capfire)
        async with r.polls.between():
            await r.mcp.stop()
            await r.mcp.start()
        event = await stream.next_event()
        r.gate.set()
    [wait] = logs(capfire, WAIT_SPAN)
    [failed] = logs(capfire, FAILED_LOG)
    [given_up] = logs(capfire, _GIVEN_UP_LOG)
    assert frame_of(event) == Snapshot(
        task_id=task_id, status="failed", error=LOST_TASK
    )
    assert (failed.attributes or {}).get("task_id") == task_id
    assert (failed.attributes or {}).get("logfire.level_num") == WARN
    assert (given_up.attributes or {}).get("task_id") == task_id
    assert (given_up.attributes or {}).get("reason") == LOST_TASK
    assert (given_up.attributes or {}).get("logfire.level_num") == WARN
    assert wait.status.status_code is StatusCode.UNSET
    assert exception_types(wait) == []
    assert logs(capfire, LOST_LOG) == []
    assert [
        span.name
        for span in capfire.exporter.exported_spans
        if span.name in {LOST, REOPENED}
        and span.parent is not None
        and span.parent.span_id == span_context(wait).span_id
    ] == []
    assert len(not_found_spans(capfire)) == 3
    assert error_records(capfire) == []


async def request(r: Rig, method: str, task_id: str) -> httpx2.Response:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await r.served.http.request(method, f"/tasks/{task_id}")


SCHEDULING_ALLOWANCE: Final = 0.4

METHODS: Final = [("GET", GET), ("DELETE", CANCEL)]


@pytest.mark.parametrize(("http_method", "mcp_method"), METHODS)
async def test_a_read_or_cancel_of_an_unresponsive_server_gets_503_after_one_request(
    capfire: CaptureLogfire, http_method: str, mcp_method: str
) -> None:
    async with rig(instrument=True) as r:
        task_id = await post_created(r, capfire)
        await wait_for_logs(capfire, RECEIVED, 1)
        async with r.polls.between():
            r.held.hold(GET)
            r.held.hold(CANCEL)
            before = (r.held.seen[mcp_method], sent(capfire, mcp_method))
            response = await request(r, http_method, task_id)
            after = (r.held.seen[mcp_method], sent(capfire, mcp_method))
        await release_agent(r, capfire)
    assert_unavailable(response)
    assert after[0] - before[0] == 1
    assert after[1] - before[1] == 1
    assert agent_run_errors(capfire) == []
    assert error_records(capfire) == []


@pytest.mark.parametrize(("http_method", "mcp_method"), METHODS)
async def test_a_read_or_cancel_during_the_waits_reconnect_gets_503_at_the_deadline(
    capfire: CaptureLogfire,
    monkeypatch: pytest.MonkeyPatch,
    http_method: str,
    mcp_method: str,
) -> None:
    monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", 0.5)
    async with rig(attempts=20, instrument=True) as r:
        task_id = await post_created(r, capfire)
        await wait_for_logs(capfire, RECEIVED, 1)
        async with r.polls.between():
            await r.mcp.stop()
            await r.mcp.start(silent_app())
        await wait_for_logs(capfire, LOST_LOG, 1)
        before = sent(capfire, mcp_method)
        started = time.monotonic()
        response = await request(r, http_method, task_id)
        elapsed = time.monotonic() - started
        await release_agent(r, capfire)
    assert_unavailable(response)
    assert 0.5 <= elapsed < EVENT_TIMEOUT
    assert sent(capfire, mcp_method) == before
    assert agent_run_errors(capfire) == []
    assert error_records(capfire) == []


async def test_a_start_during_the_waits_reconnect_gets_503_at_the_deadline(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", 0.5)
    start = f"tools/call {ANALYZE_TEXT}"
    async with rig(attempts=20, instrument=True) as r:
        await wait_for_logs(capfire, "subscribed to {event_type}", 1)
        _ = await post_created(r, capfire)
        await wait_for_logs(capfire, RECEIVED, 1)
        async with r.polls.between():
            await r.mcp.stop()
            await r.mcp.start(silent_app())
        await wait_for_logs(capfire, LOST_LOG, 1)
        before = sent(capfire, start)
        started = time.monotonic()
        async with asyncio.timeout(EVENT_TIMEOUT):
            response = await r.served.post_task({"text": "During the outage."})
        elapsed = time.monotonic() - started
        await release_agent(r, capfire)
    assert_unavailable(response)
    assert 0.5 <= elapsed < 0.5 + SCHEDULING_ALLOWANCE
    assert before == 1
    assert sent(capfire, start) == before
    assert agent_run_errors(capfire) == []
    assert error_records(capfire) == []


async def refuses_connections(mcp: RestartableMcpServer) -> bool:
    """Whether a new connection to the server's port is refused."""
    address = urlparse(mcp.url)
    try:
        async with asyncio.timeout(EVENT_TIMEOUT):
            _, writer = await asyncio.open_connection(address.hostname, address.port)
    except ConnectionRefusedError:
        return True
    writer.close()
    return False


async def test_a_status_read_in_flight_at_a_server_stop_is_answered_without_error(
    capfire: CaptureLogfire,
) -> None:
    async with (
        rig(request_timeout=None, instrument=True) as r,
        r.served.events(graceful=True),
    ):
        async with asyncio.timeout(EVENT_TIMEOUT):
            task_id = await post_created(r, capfire)
            await wait_for_logs(capfire, RECEIVED, 1)
        async with r.polls.between():
            r.held.hold(GET)
            read = asyncio.create_task(request(r, "GET", task_id))
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await r.held.held.wait()
            await r.mcp.drain()
            listener_closed = await refuses_connections(r.mcp)
            r.held.release()
            response = await read
        await release_agent(r, capfire)
    [reading] = finished(capfire, "GET /tasks/")
    reads = [
        span
        for span in finished(capfire, STATUS_READ)
        if descends_from(capfire, span, reading)
    ]
    assert listener_closed
    assert response.status_code == 200
    assert [is_error(span) for span in reads] == [False]
    assert agent_run_errors(capfire) == []
    assert error_records(capfire) == []


async def test_a_status_read_cancelled_at_the_end_of_the_grace_period_gets_503(
    capfire: CaptureLogfire,
) -> None:
    async with (
        rig(request_timeout=None, instrument=True) as r,
        r.served.events(graceful=True),
    ):
        async with asyncio.timeout(EVENT_TIMEOUT):
            task_id = await post_created(r, capfire)
            await wait_for_logs(capfire, RECEIVED, 1)
        async with r.polls.between():
            r.held.hold(GET)
            read = asyncio.create_task(request(r, "GET", task_id))
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await r.held.held.wait()
            await r.mcp.drain(grace=1)
            response = await read
        r.held.release()
        await release_agent(r, capfire)
    [reading] = finished(capfire, "GET /tasks/")
    errors = error_records(capfire)
    assert_unavailable(response)
    assert agent_run_errors(capfire) == []
    assert sorted((span.name, scope_name(span)) for span in errors) == [
        (f"MCP send {GET}", "mcp-python-sdk"),
        (GET, "fastmcp"),
    ]
    assert all(descends_from(capfire, span, reading) for span in errors)
    assert {span.name: exception_types(span) for span in errors} == {
        GET: ["mcp.shared.exceptions.MCPError"],
        f"MCP send {GET}": [],
    }


@pytest.mark.parametrize(
    ("http_method", "mcp_method", "recovered_status"),
    [("GET", GET, 200), ("DELETE", CANCEL, 204)],
)
async def test_a_read_or_cancel_answered_with_an_error_response_gets_503(
    capfire: CaptureLogfire, http_method: str, mcp_method: str, recovered_status: int
) -> None:
    async with rig(instrument=True) as r:
        task_id = await post_created(r, capfire)
        await wait_for_logs(capfire, RECEIVED, 1)
        async with r.polls.between():
            r.errors.arm(mcp_method, 1)
            response = await request(r, http_method, task_id)
            recovered = await request(r, http_method, task_id)
        if http_method == "DELETE":
            await wait_for_logs(capfire, "task stopped {task_id}", 1)
        else:
            await release_agent(r, capfire)
    assert_unavailable(response)
    assert recovered.status_code == recovered_status
    [failing, _recovering] = finished(capfire, f"{http_method} /tasks/")
    assert [
        descends_from(capfire, span, failing) for span in finished(capfire, LOST)
    ] == [True]
    assert agent_run_errors(capfire) == []
    assert {span.name for span in error_records(capfire)} == {
        f"MCP send {mcp_method}",
        mcp_method,
    }
