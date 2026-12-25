"""A posted sentence crosses all three services in separate, linked traces."""

import asyncio
import functools
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

import logfire
import pytest
from fastapi import FastAPI
from fastmcp import FastMCP
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.context import Context, attach, detach
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind
from pydantic import TypeAdapter
from pydantic_ai.models.function import FunctionModel

from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.contract import (
    ANALYZE_TEXT,
    REPORT_FAILURE,
    WORK_AVAILABLE,
    Payload,
    Session,
    TaskCreated,
)
from mcp_harness.mcp_server import Instance
from mcp_harness.server_agent.running import Loop
from tests.conftest import (
    EVENT_TIMEOUT,
    listen,
    requester,
    tolerate_unclosed_push_stream,
)
from tests.spans import descends_from, error_records, finished, logs, span_context
from tests.support.asgi import serving
from tests.support.client import (
    FastPolls,
    ScriptedStart,
    healthy,
    http_health,
    instrumentation_undone,
    request_spans,
    tool_calls,
    wait_for_logs,
)
from tests.support.following import post, serving_server
from tests.support.server_agent import RESULT, RecordingModel, served
from tests.support.server_agent import event_agent as served_agent
from tests.support.tasks import REQUESTER_TOOLS

pytestmark = pytest.mark.asyncio
TEXT: Final = "MCP lets agents share tools, events and skills through one server."
STRINGS: Final = TypeAdapter(dict[str, str])
SUBSCRIBED = "subscribed to {event_type}"
CREATED = "task created {task_id}"
RECEIVED = "event received {event_type} {task_id}"
SELECTION = "skill selection {task_id}"
SKILL = "skill loaded {skill_uri} for {task_id}"
RUN = "agent run {task_id}"
COMPLETED = "task completed {task_id}"
RESULT_RECEIVED = "task result {task_id}"
WAIT: Final = "task wait {task_id}"
ENDINGS_FOLLOWED = "task endings followed {event_type}"
WOKEN = "task woken {task_id}"
EVENT_TASK = "event agent task {task_id}"
STATUS_READ: Final = "MCP send tasks/get"
SUBMITTED: Final = "Summarize the release notes, and leave out every price."
FLOW = (CREATED, RECEIVED, SELECTION, SKILL, RUN, COMPLETED, RESULT_RECEIVED)


def flow(capfire: CaptureLogfire) -> list[tuple[str, str]]:
    return [
        (template, str(span.attributes["task_id"]))
        for template in FLOW
        for span in logs(capfire, template)
        if span.attributes is not None
    ]


def created_task_id(capfire: CaptureLogfire) -> str:
    [log] = logs(capfire, CREATED)
    assert log.attributes is not None
    assert "source" not in log.attributes
    task_id = log.attributes["task_id"]
    assert isinstance(task_id, str)
    return task_id


def assert_flow(capfire: CaptureLogfire, task_id: str) -> None:
    assert flow(capfire) == [(template, task_id) for template in FLOW]
    records = [record for template in FLOW for record in logs(capfire, template)]
    times = [record.start_time or 0 for record in records]
    assert times == sorted(times)


@asynccontextmanager
async def event_agent(
    capfire: CaptureLogfire,
    server: FastMCP[None],
    model: RecordingModel,
    hold: asyncio.Event,
) -> AsyncGenerator[None]:
    """Run the event agent against `server`, its model held until `hold` is set.

    The listener starts inside a span that has nothing to do with any task. The
    loop turns once after the stop, so the tasks the cancelled listener
    left behind are released while the caller's tolerance of unclosed push
    streams is still in place.
    """
    loop = Loop(served(server), model.worker(hold), attempts=1)
    token = attach(Context())
    try:
        with logfire.span("unrelated listener context"):
            listening = asyncio.create_task(loop.run())
    finally:
        detach(token)
    try:
        await wait_for_logs(capfire, SUBSCRIBED, 2)
        yield
    finally:
        _ = listening.cancel()
        with pytest.raises(asyncio.CancelledError):
            await listening
        await asyncio.sleep(0)


def client_app(
    server: FastMCP[None], model: FunctionModel, polls: FastPolls
) -> FastAPI:
    return App(
        lambda: requester(server),
        healthy,
        model,
        attempts=1,
        sleep=polls,
    ).build()


def completed(task_id: str) -> Snapshot:
    return Snapshot(task_id=task_id, status="completed", result=RESULT)


def status_reads(capfire: CaptureLogfire, wait: ReadableSpan) -> list[ReadableSpan]:
    """The status reads the wait made: one per poll, and no other."""
    return [
        read
        for read in finished(capfire, STATUS_READ)
        if descends_from(capfire, read, wait)
    ]


def wait_span(capfire: CaptureLogfire, task_id: str) -> ReadableSpan:
    [span] = [
        span
        for span in logs(capfire, WAIT)
        if (span.attributes or {}).get("task_id") == task_id
    ]
    return span


async def test_posted_text_is_processed_and_streamed(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()
    model = RecordingModel()
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    polls = FastPolls()
    app = client_app(server, ScriptedStart().model, polls)
    with tolerate_unclosed_push_stream(), instrumentation_undone(monkeypatch):
        _ = logfire.instrument_fastapi(app)
        async with (
            event_agent(capfire, server, model, gate),
            serving(app) as served,
            served.events(graceful=True) as stream,
        ):
            await wait_for_logs(capfire, ENDINGS_FOLLOWED, 3)
            polls.arm()
            posted = await served.post_task({"text": TEXT})
            task_id = STRINGS.validate_json(posted.content)["task_id"]
            await polls.entered()
            working = await served.http.get(f"/tasks/{task_id}")
            gate.set()
            event = await stream.next_event()
            polls.release()
            await wait_for_logs(capfire, EVENT_TASK, 1)
            fetched = await served.http.get(f"/tasks/{task_id}")
    [request] = request_spans(capfire, "POST /tasks")
    span = wait_span(capfire, task_id)
    assert posted.status_code == 201
    assert task_id == created_task_id(capfire)
    assert Snapshot.model_validate_json(working.content) == Snapshot(
        task_id=task_id, status="working"
    )
    assert event["event"] == "task.completed"
    assert event["id"] == task_id
    assert Snapshot.model_validate_json(event["data"]) == completed(task_id)
    assert Snapshot.model_validate_json(fetched.content) == completed(task_id)
    assert_flow(capfire, task_id)
    assert {
        str((log.attributes or {}).get("event_type"))
        for log in logs(capfire, ENDINGS_FOLLOWED)
    } == {"work.completed", "work.failed", "work.cancelled"}
    [woken] = logs(capfire, WOKEN)
    [outcome] = logs(capfire, RESULT_RECEIVED)
    assert (woken.attributes or {}).get("event_type") == "work.completed"
    assert descends_from(capfire, woken, span)
    assert (woken.start_time or 0) <= (outcome.start_time or 0)
    assert len(status_reads(capfire, span)) == 2
    assert span.parent is None
    assert [link.context for link in span.links] == [request.get_span_context()]
    assert error_records(capfire) == []

    assert_trace(capfire, task_id, request, span)


def assert_trace(
    capfire: CaptureLogfire,
    task_id: str,
    request: ReadableSpan,
    span: ReadableSpan,
) -> None:
    [root] = logs(capfire, EVENT_TASK)
    subscriptions = logs(capfire, SUBSCRIBED)
    [subscription] = [
        log
        for log in subscriptions
        if (log.attributes or {}).get("event_type") == "work.available"
    ]
    assert [(log.attributes or {}).get("event_type") for log in subscriptions] == [
        "work.available",
        "work.cancelled",
    ]
    [outside] = logs(capfire, "unrelated listener context")
    [hand_back] = [
        record
        for record in finished(capfire, "tools/call submit_result")
        if record.kind is SpanKind.CLIENT and descends_from(capfire, record, root)
    ]
    assert root.parent is None
    assert (root.attributes or {}).get("task_id") == task_id
    request_trace, wait_trace, event_trace = (
        span_context(record).trace_id for record in (request, span, root)
    )
    assert len({request_trace, wait_trace, event_trace}) == 3
    assert span_context(subscription).trace_id != event_trace
    assert span_context(subscription).trace_id == span_context(outside).trace_id
    for template in (RECEIVED, SELECTION, SKILL, RUN):
        [record] = logs(capfire, template)
        assert descends_from(capfire, record, root)
    [creation] = logs(capfire, CREATED)
    [completion] = logs(capfire, COMPLETED)
    [result] = logs(capfire, RESULT_RECEIVED)
    assert descends_from(capfire, creation, request)
    assert descends_from(capfire, completion, hand_back)
    assert descends_from(capfire, result, span)
    [run] = logs(capfire, RUN)
    assert (run.end_time or 0) <= (hand_back.start_time or 0)


async def test_a_post_whose_model_calls_a_worker_tool_leaves_another_task_alone(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    scripted = ScriptedStart()
    app = client_app(server, scripted.model, FastPolls())
    with tolerate_unclosed_push_stream(), instrumentation_undone(monkeypatch):
        async with (
            event_agent(capfire, server, RecordingModel(), gate),
            serving(app) as served,
            served.events(graceful=True) as stream,
        ):
            await wait_for_logs(capfire, ENDINGS_FOLLOWED, 3)
            first = STRINGS.validate_json(
                (await served.post_task({"text": TEXT})).content
            )["task_id"]
            scripted.responses = [
                tool_calls(ANALYZE_TEXT, [Payload.process(TEXT)]),
                tool_calls(REPORT_FAILURE, [Payload.fail(first, "intruded")]),
                tool_calls(ANALYZE_TEXT, [Payload.process(SUBMITTED)]),
            ]
            posted = await served.post_task({"text": SUBMITTED})
            second = STRINGS.validate_json(posted.content)["task_id"]
            gate.set()
            events = [await stream.next_event(), await stream.next_event()]
    assert posted.status_code == 201
    assert scripted.function_tools == [REQUESTER_TOOLS] * 3
    assert [event["event"] for event in events] == ["task.completed"] * 2
    assert [Snapshot.model_validate_json(event["data"]) for event in events] == [
        completed(first),
        completed(second),
    ]
    assert logs(capfire, "task errored {task_id}") == []
    assert error_records(capfire) == []


async def test_the_posted_text_reaches_the_task_unchanged(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    model = RecordingModel()
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    monkeypatch.setattr("pydantic_ai.Agent._instrument_default", False)
    logfire.instrument_pydantic_ai()
    with instrumentation_undone(monkeypatch):
        async with (
            serving_server(server.http_app(path="/mcp")) as mcp,
            Session.http(mcp.url, EventsClientExtension()) as subscriber,
            served_agent(mcp, model.worker()),
        ):
            client = App(
                connect=functools.partial(
                    Session.http, mcp.url, EventsClientExtension()
                ),
                health=http_health(mcp.url),
                model=ScriptedStart().model,
                attempts=1,
                sleep=FastPolls(),
            ).build()
            _ = logfire.instrument_fastapi(client)
            await wait_for_logs(capfire, SUBSCRIBED, 2)
            async with (
                serving(client) as served,
                served.events(graceful=True) as stream,
            ):
                received = await listen(subscriber, WORK_AVAILABLE)
                task_id = await post(served, SUBMITTED)
                [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
                event = await stream.next_event()
                await wait_for_logs(capfire, EVENT_TASK, 1)
    [request] = request_spans(capfire, "POST /tasks")
    span = wait_span(capfire, task_id)
    assert TaskCreated.parse(occurrence) == TaskCreated(
        task_id=task_id, description=SUBMITTED
    )
    assert model.prompts == [SUBMITTED]
    assert event["event"] == "task.completed"
    assert event["id"] == task_id
    assert_flow(capfire, task_id)
    assert error_records(capfire) == []
    assert span.parent is None
    assert [link.context for link in span.links] == [request.get_span_context()]
    [root] = logs(capfire, EVENT_TASK)
    [hand_back] = [
        record
        for record in finished(capfire, "tools/call submit_result")
        if record.kind is SpanKind.CLIENT and descends_from(capfire, record, root)
    ]
    assert root.parent is None
    assert (root.attributes or {}).get("task_id") == task_id
    assert len({span_context(record).trace_id for record in (request, span, root)}) == 3
    for template in (RECEIVED, SELECTION, SKILL, RUN):
        [record] = logs(capfire, template)
        assert descends_from(capfire, record, root)
    [creation] = logs(capfire, CREATED)
    [completion] = logs(capfire, COMPLETED)
    [result] = logs(capfire, RESULT_RECEIVED)
    assert descends_from(capfire, creation, request)
    assert descends_from(capfire, completion, hand_back)
    assert descends_from(capfire, result, span)
    [agent] = finished(capfire, "invoke_agent client-agent")
    assert descends_from(capfire, agent, request)
