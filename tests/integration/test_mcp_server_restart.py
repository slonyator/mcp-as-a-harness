"""The client agent keeps working across an MCP server restart.

The MCP server is real: Streamable HTTP on a loopback port, stopped and started
again under the running app.
"""

import asyncio
import functools
import time
from collections.abc import Generator
from typing import Final

import httpx2
import logfire
import pytest
from fastapi import FastAPI
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind
from pydantic import TypeAdapter

from mcp_harness import telemetry
from mcp_harness.client import gateway
from mcp_harness.client.api import App
from mcp_harness.client.broadcast import LOST_TASK
from mcp_harness.client.gateway import Snapshot
from mcp_harness.client.tasks import Receipt
from mcp_harness.contract import PROTOCOL_ERROR, Session
from mcp_harness.mcp_server import __main__ as server_entry
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT
from tests.spans import error_records, is_error, logs
from tests.support.asgi import Served, serving
from tests.support.client import (
    LOST,
    WARN,
    FastPolls,
    StartTaskModel,
    connection_logs,
    instrumentation_undone,
    logged_task_ids,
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
    release_agent,
    rig,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.tasks import RejectTaskReads, hand_back_when_waiting, wait_created
from tests.support.unreachable import error_responses, silent_app

pytestmark = pytest.mark.asyncio

SUBMISSION: Final = TypeAdapter(Receipt)
RESULT_LOG: Final = "task result {task_id}"
CREATED_LOG: Final = "task created {task_id}"
STATUS_READ: Final = "MCP send tasks/get"
RECEIVED: Final = "event received {event_type} {task_id}"


@pytest.fixture(autouse=True)
def traced_requests(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    """Trace every app's requests as `__main__` does, undone after the test."""
    with instrumentation_undone(monkeypatch):
        yield


def app_for(mcp: RestartableMcpServer) -> FastAPI:
    connect = functools.partial(Session.http, mcp.url)
    app = App(
        connect, mcp.url, StartTaskModel().model, attempts=1, sleep=FastPolls()
    ).build()
    _ = logfire.instrument_fastapi(app)
    return app


async def completed_and_followed(
    mcp: RestartableMcpServer, served: Served, capfire: CaptureLogfire, text: str
) -> str:
    """Start a Task, hand its result back and wait until the wait logged it."""
    task_id = await post(served, text)
    async with Session.http(mcp.url) as worker:
        await hand_back_when_waiting(worker, capfire, task_id)
    await wait_for_logs(capfire, RESULT_LOG, 1)
    return task_id


async def get(app: Served, path: str) -> httpx2.Response:
    """GET a response that ends; an event stream that opens instead times out."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await app.http.get(path)


def assert_unavailable(response: httpx2.Response) -> None:
    assert response.status_code == 503
    assert response.headers["content-type"] == "application/json"
    assert response.content == b'{"detail":"MCP server unavailable"}'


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


async def test_a_post_during_an_outage_gets_503(capfire: CaptureLogfire) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        await mcp.stop()
        async with asyncio.timeout(EVENT_TIMEOUT):
            response = await served.post_task({"text": "During the outage."})
    assert_unavailable(response)
    assert error_records(capfire) == []


async def test_a_post_after_an_outage_creates_a_task() -> None:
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


async def test_a_post_after_an_idle_restart_creates_a_task(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        await mcp.stop()
        await mcp.start()
        task_id = await post(served, "After the restart.")
        read = await served.http.get(f"/tasks/{task_id}")
    assert logged_task_ids(capfire, CREATED_LOG) == [task_id]
    assert Snapshot.model_validate_json(read.content).status == "working"
    assert connection_logs(capfire) == []


async def test_a_restart_that_no_request_hits_keeps_the_client(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        await mcp.stop()
        await mcp.start()
        task_id = await completed_and_followed(mcp, served, capfire, "After it.")
    assert logged_task_ids(capfire, RESULT_LOG) == [task_id]
    assert logs(capfire, "task wait {task_id}")
    assert connection_logs(capfire) == []


async def test_a_server_that_answers_with_an_http_error_gets_503_then_recovers(
    capfire: CaptureLogfire,
) -> None:
    async with RestartableMcpServer() as mcp, serving(app_for(mcp)) as served:
        task_id = await completed_and_followed(mcp, served, capfire, "Then break.")
        await mcp.stop()
        broken = error_responses(
            create_server().http_app(path="/mcp"), "tasks/get", count=1
        )
        await mcp.start(broken)
        refused = await get(served, f"/tasks/{task_id}")
        recovered = await get(served, f"/tasks/{task_id}")
    assert_unavailable(refused)
    assert recovered.status_code == 404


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
    server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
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
                with pytest.raises(PROTOCOL_ERROR, match="bad params for test"):
                    _ = await get(served, f"/tasks/{task_id}")
    spans = not_found_spans(capfire)
    assert len(spans) == 3
    assert all(is_error(span) for span in spans)


def frame_of(event: dict[str, str]) -> Snapshot:
    return Snapshot.model_validate_json(event["data"])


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
        task_id = await post(r.served)
        await wait_created(capfire, task_id)
        async with r.polls.between():
            await r.mcp.stop()
        await wait_for_logs(capfire, LOST_LOG, 1)
        await r.mcp.start()
        event = await stream.next_event()
        read = await get(r.served, f"/tasks/{task_id}")
        r.gate.set()
        again = await post(r.served)
        completed = await stream.next_event()
    assert frame_of(event) == Snapshot(
        task_id=task_id, status="failed", error=LOST_TASK
    )
    assert event["event"] == "task.failed"
    assert read.status_code == 404
    assert (completed["event"], completed["id"]) == ("task.completed", again)
    assert [
        span.name
        for span in capfire.exporter.exported_spans
        if span.name in {LOST_LOG, "MCP connection reopened", FAILED_LOG}
        and (span.attributes or {}).get("task_id", task_id) == task_id
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ] == [LOST_LOG, "MCP connection reopened", FAILED_LOG]
    assert error_records(capfire) == []


async def test_a_task_forgotten_between_polls_fails_without_error(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await post(r.served)
        await wait_created(capfire, task_id)
        async with r.polls.between():
            await r.mcp.stop()
            await r.mcp.start()
        event = await stream.next_event()
        r.gate.set()
    assert frame_of(event) == Snapshot(
        task_id=task_id, status="failed", error=LOST_TASK
    )
    assert logs(capfire, LOST_LOG) == []
    assert connection_logs(capfire) == []
    assert len(not_found_spans(capfire)) == 3
    assert error_records(capfire) == []


async def request(r: Rig, method: str, task_id: str) -> httpx2.Response:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await r.served.http.request(method, f"/tasks/{task_id}")


METHODS: Final = [("GET", GET), ("DELETE", CANCEL)]


@pytest.mark.parametrize(("http_method", "mcp_method"), METHODS)
async def test_a_read_or_cancel_of_an_unresponsive_server_gets_503_after_one_request(
    capfire: CaptureLogfire, http_method: str, mcp_method: str
) -> None:
    async with rig(instrument=True) as r:
        task_id = await post(r.served)
        await wait_created(capfire, task_id)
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
        task_id = await post(r.served)
        await wait_created(capfire, task_id)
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


@pytest.mark.parametrize(("http_method", "mcp_method"), METHODS)
async def test_a_read_or_cancel_answered_with_an_error_response_gets_503(
    capfire: CaptureLogfire, http_method: str, mcp_method: str
) -> None:
    async with rig(instrument=True) as r:
        task_id = await post(r.served)
        await wait_created(capfire, task_id)
        await wait_for_logs(capfire, RECEIVED, 1)
        async with r.polls.between():
            r.errors.arm(mcp_method, 1)
            response = await request(r, http_method, task_id)
        await release_agent(r, capfire)
    assert_unavailable(response)
    assert connection_logs(capfire)[0][0] == LOST
    assert agent_run_errors(capfire) == []
    assert {span.name for span in error_records(capfire)} == {
        f"MCP send {mcp_method}",
        mcp_method,
    }
