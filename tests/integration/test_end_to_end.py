"""End to end in process: client app, MCP server and event agent on one server."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import partial
from typing import Final

import logfire
import pytest
from fastapi import FastAPI
from fastmcp import FastMCP
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import TypeAdapter

from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.contract import Session
from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent.events import Listener
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.spans import error_records, logs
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
FLOW = (CREATED, RECEIVED, SKILL, RUN, COMPLETED, RESULT_RECEIVED)


def flow(capfire: CaptureLogfire) -> list[tuple[str, str]]:
    return [
        (template, str(span.attributes["task_id"]))
        for template in FLOW
        for span in logs(capfire, template)
        if span.attributes is not None
    ]


def ordering(capfire: CaptureLogfire) -> list[str]:
    return [
        str(span.attributes["logfire.msg_template"])
        for span in capfire.exporter.exported_spans
        if span.attributes is not None
        and span.attributes.get("logfire.msg_template") in FLOW
        and (span.attributes.get("logfire.span_type") != "pending_span")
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
    order = ordering(capfire)
    assert order.index(RECEIVED) < order.index(SKILL) < order.index(RUN)
    assert order.index(RUN) < order.index(COMPLETED)
    assert order.index(RUN) < order.index(RESULT_RECEIVED)


@asynccontextmanager
async def event_agent(
    capfire: CaptureLogfire,
    server: FastMCP[None],
    model: RecordingModel,
    hold: asyncio.Event,
) -> AsyncGenerator[None]:
    """Run the event agent against `server`, its model held until `hold` is set."""
    async with Session(partial(connect_agent, server), attempts=1) as session:
        listener = Listener(session, model.agent(hold))
        running = asyncio.create_task(listener.run())
        await wait_for_logs(capfire, SUBSCRIBED, 1)
        yield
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


async def test_posted_text_is_processed_and_streamed(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()
    model = RecordingModel()
    scripted = StartTaskModel()
    server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
    app = client_app(server, scripted)
    with tolerate_unclosed_push_stream(), instrumentation_undone(monkeypatch):
        _ = logfire.instrument_fastapi(app)
        async with (
            event_agent(capfire, server, model, gate),
            serving(app) as served,
            served.events(graceful=True) as stream,
        ):
            posted = await served.post_task({"text": TEXT})
            task_id = STRINGS.validate_json(posted.content)["task_id"]
            working = await served.http.get(f"/tasks/{task_id}")
            gate.set()
            event = await stream.next_event()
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
