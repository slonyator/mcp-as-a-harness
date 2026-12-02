"""End to end in process: client app, MCP server and event agent on one server."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

import pytest
from fastapi import FastAPI
from fastmcp import FastMCP
from logfire.testing import CaptureLogfire
from pydantic import TypeAdapter

from mcp_harness.client_agent.api import create_app
from mcp_harness.contract import Task
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.timer import AUTONOMOUS_DESCRIPTION
from mcp_harness.server_agent.consumer import consume
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.spans import logs
from tests.unit.client_agent.asgi import serving
from tests.unit.client_agent.support import REPLY, CreateTaskModel
from tests.unit.server_agent.helpers import RESULT, RecordingModel, connect_agent

pytestmark = pytest.mark.asyncio
TEXT: Final = "MCP lets agents share tools, events and skills through one server."
STRINGS: Final = TypeAdapter(dict[str, str])
TIMER_DELAY_SECONDS: Final = 1.0
CREATED = "task created {task_id} source={source}"
RECEIVED = "event received {event_type} {task_id}"
SKILL = "skill loaded {skill_uri} for {task_id}"
RUN = "agent run {task_id}"
COMPLETED = "task completed {task_id}"
RESULT_RECEIVED = "task result {task_id}"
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


def created_task_id(capfire: CaptureLogfire, source: str) -> str:
    [log] = logs(capfire, CREATED)
    assert log.attributes is not None
    assert log.attributes["source"] == source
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
    server: FastMCP[None], model: RecordingModel
) -> AsyncGenerator[None]:
    """Run the event agent against `server` for the length of the block."""
    ready = asyncio.Event()
    async with connect_agent(server) as agent_client:
        consumer = asyncio.create_task(
            consume(agent_client, model.agent(), ready=ready)
        )
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await ready.wait()
        yield
        _ = consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer


def client_app(server: FastMCP[None], scripted: CreateTaskModel) -> FastAPI:
    return create_app(lambda: connect(server), server, scripted.model, attempts=1)


def completed(task_id: str, description: str) -> Task:
    return Task(
        task_id=task_id, description=description, status="completed", result=RESULT
    )


async def test_posted_text_is_processed_and_streamed(capfire: CaptureLogfire) -> None:
    model = RecordingModel()
    scripted = CreateTaskModel()
    server = create_server()
    app = client_app(server, scripted)
    with tolerate_unclosed_push_stream():
        async with (
            event_agent(server, model),
            serving(app) as served,
            served.events(graceful=True) as stream,
        ):
            posted = await served.post_task({"text": TEXT})
            event = await stream.next_event()
            task_id = STRINGS.validate_json(posted.content)["task_id"]
            fetched = await served.http.get(f"/tasks/{task_id}")
    assert STRINGS.validate_json(posted.content)["reply"] == REPLY
    assert task_id == created_task_id(capfire, "client")
    assert scripted.prompts == [TEXT]
    assert model.prompts == [TEXT]
    assert event["id"] == task_id
    assert Task.model_validate_json(event["data"]) == completed(task_id, TEXT)
    assert Task.model_validate_json(fetched.content) == completed(task_id, TEXT)
    assert_flow(capfire, task_id)


async def test_timer_task_is_processed_and_streamed_without_input(
    capfire: CaptureLogfire,
) -> None:
    model = RecordingModel()
    scripted = CreateTaskModel()
    server = create_server(autonomous_delay_seconds=TIMER_DELAY_SECONDS)
    app = client_app(server, scripted)
    with tolerate_unclosed_push_stream():
        async with (
            event_agent(server, model),
            serving(app) as served,
            served.events(graceful=True) as stream,
        ):
            event = await stream.next_event()
    task_id = created_task_id(capfire, "timer")
    assert scripted.prompts == []
    assert model.prompts == [AUTONOMOUS_DESCRIPTION]
    assert event["id"] == task_id
    assert Task.model_validate_json(event["data"]) == completed(
        task_id, AUTONOMOUS_DESCRIPTION
    )
    assert_flow(capfire, task_id)
