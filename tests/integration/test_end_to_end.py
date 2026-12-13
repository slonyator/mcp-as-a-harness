"""End to end in process: client app, MCP server and event agent on one server."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from contextvars import Context as TaskContext
from functools import partial
from typing import Final

import logfire
import pytest
from fastapi import FastAPI
from fastmcp import FastMCP
from logfire.testing import CaptureLogfire
from opentelemetry.context import Context, attach, detach
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind
from pydantic import TypeAdapter

from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.contract import Session
from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent.events import Listener
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.spans import descends_from, error_records, finished, logs, span_context
from tests.support.asgi import serving
from tests.support.client import (
    REPLY,
    FastPolls,
    StartTaskModel,
    instrumentation_undone,
    request_spans,
    wait_for_logs,
)
from tests.support.server_agent import RESULT, RecordingModel, connect_agent

pytestmark = pytest.mark.asyncio
TEXT: Final = "MCP lets agents share tools, events and skills through one server."
STRINGS: Final = TypeAdapter(dict[str, str])
SUBSCRIBED = "subscribed to {event_type}"
CREATED = "task created {task_id}"
RECEIVED = "event received {event_type} {task_id}"
SKILL = "skill loaded {skill_uri} for {task_id}"
RUN = "agent run {task_id}"
COMPLETED = "task completed {task_id}"
RESULT_RECEIVED = "task result {task_id}"
WAIT: Final = "task wait {task_id}"
EVENT_TASK = "event agent task {task_id}"
FLOW = (CREATED, RECEIVED, SKILL, RUN, COMPLETED, RESULT_RECEIVED)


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
    *,
    ambient: bool,
) -> AsyncGenerator[None]:
    """Run the event agent against `server`, its model held until `hold` is set."""
    async with Session(partial(connect_agent, server), attempts=1) as session:
        listener = Listener(session, model.agent(hold))
        token = attach(Context())
        try:
            with logfire.span("unrelated listener context"):
                running = asyncio.create_task(
                    listener.run(), context=None if ambient else TaskContext()
                )
        finally:
            detach(token)
        try:
            await wait_for_logs(capfire, SUBSCRIBED, 1)
            yield
        finally:
            _ = running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running


def client_app(server: FastMCP[None], scripted: StartTaskModel) -> FastAPI:
    return App(
        lambda: connect(server),
        server,
        scripted.model,
        attempts=1,
        sleep=FastPolls(),
    ).build()


def completed(task_id: str) -> Snapshot:
    return Snapshot(task_id=task_id, status="completed", result=RESULT)


def wait_span(capfire: CaptureLogfire, task_id: str) -> ReadableSpan:
    [span] = [
        span
        for span in logs(capfire, WAIT)
        if (span.attributes or {}).get("task_id") == task_id
    ]
    return span


@pytest.mark.parametrize("ambient", [False, True], ids=["empty", "ambient"])
async def test_posted_text_is_processed_and_streamed(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch, *, ambient: bool
) -> None:
    gate = asyncio.Event()
    model = RecordingModel()
    scripted = StartTaskModel()
    server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
    app = client_app(server, scripted)
    with tolerate_unclosed_push_stream(), instrumentation_undone(monkeypatch):
        _ = logfire.instrument_fastapi(app)
        async with (
            event_agent(capfire, server, model, gate, ambient=ambient),
            serving(app) as served,
            served.events(graceful=True) as stream,
        ):
            posted = await served.post_task({"text": TEXT})
            task_id = STRINGS.validate_json(posted.content)["task_id"]
            working = await served.http.get(f"/tasks/{task_id}")
            gate.set()
            event = await stream.next_event()
            await wait_for_logs(capfire, EVENT_TASK, 1)
            fetched = await served.http.get(f"/tasks/{task_id}")
    [request] = request_spans(capfire, "POST /tasks")
    span = wait_span(capfire, task_id)
    assert posted.status_code == 201
    assert STRINGS.validate_json(posted.content)["reply"] == REPLY
    assert task_id == created_task_id(capfire)
    assert scripted.prompts == [TEXT]
    assert model.prompts == [TEXT]
    assert Snapshot.model_validate_json(working.content) == Snapshot(
        task_id=task_id, status="working"
    )
    assert event["event"] == "task.completed"
    assert event["id"] == task_id
    assert Snapshot.model_validate_json(event["data"]) == completed(task_id)
    assert Snapshot.model_validate_json(fetched.content) == completed(task_id)
    assert_flow(capfire, task_id)
    assert span.parent is None
    assert [link.context for link in span.links] == [request.get_span_context()]
    assert error_records(capfire) == []

    assert_trace(capfire, task_id, request, span, ambient=ambient)


def assert_trace(
    capfire: CaptureLogfire,
    task_id: str,
    request: ReadableSpan,
    span: ReadableSpan,
    *,
    ambient: bool,
) -> None:
    [root] = logs(capfire, EVENT_TASK)
    [subscription] = logs(capfire, SUBSCRIBED)
    [outside] = logs(capfire, "unrelated listener context")
    [hand_back] = [
        record
        for record in finished(capfire, "tools/call complete_task")
        if record.kind is SpanKind.CLIENT and descends_from(capfire, record, root)
    ]
    assert root.parent is None
    assert (root.attributes or {}).get("task_id") == task_id
    request_trace, wait_trace, event_trace = (
        span_context(record).trace_id for record in (request, span, root)
    )
    assert len({request_trace, wait_trace, event_trace}) == 3
    assert span_context(subscription).trace_id != event_trace
    if ambient:
        assert span_context(subscription).trace_id == span_context(outside).trace_id
    for template in (RECEIVED, SKILL, RUN):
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
