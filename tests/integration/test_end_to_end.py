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
from tests.client_agent.asgi import serving
from tests.client_agent.support import REPLY, CreateTaskModel
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.server_agent.helpers import RESULT, RecordingModel, connect_agent, logs

pytestmark = pytest.mark.asyncio

TEXT: Final = "MCP lets agents share tools, events and skills through one server."
STRINGS: Final = TypeAdapter(dict[str, str])

_CREATED = "task created {task_id} source={source}"
_RECEIVED = "event received {event_type} {task_id}"
_SKILL = "skill loaded {skill_uri} for {task_id}"
_RUN = "agent run {task_id}"
_COMPLETED = "task completed {task_id}"
_RESULT_RECEIVED = "task result {task_id}"
_FLOW = (_CREATED, _RECEIVED, _SKILL, _RUN, _COMPLETED, _RESULT_RECEIVED)


def _flow(capfire: CaptureLogfire) -> list[tuple[str, object]]:
    return [
        (template, span.attributes["task_id"])
        for template in _FLOW
        for span in logs(capfire, template)
        if span.attributes is not None
    ]


def _order(capfire: CaptureLogfire) -> list[str]:
    return [
        str(span.attributes["logfire.msg_template"])
        for span in capfire.exporter.exported_spans
        if span.attributes is not None
        and span.attributes.get("logfire.msg_template") in _FLOW
        and span.attributes.get("logfire.span_type") != "pending_span"
    ]


def _created_task_id(capfire: CaptureLogfire, source: str) -> str:
    [log] = logs(capfire, _CREATED)
    assert log.attributes is not None
    assert log.attributes["source"] == source
    task_id = log.attributes["task_id"]
    assert isinstance(task_id, str)
    return task_id


def _assert_flow(capfire: CaptureLogfire, task_id: str) -> None:
    assert _flow(capfire) == [(template, task_id) for template in _FLOW]
    order = _order(capfire)
    assert order.index(_RECEIVED) < order.index(_SKILL) < order.index(_RUN)
    assert order.index(_RUN) < order.index(_COMPLETED)
    assert order.index(_RUN) < order.index(_RESULT_RECEIVED)


@asynccontextmanager
async def _event_agent(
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


def _client_app(server: FastMCP[None], scripted: CreateTaskModel) -> FastAPI:
    return create_app(lambda: connect(server), server, scripted.model, attempts=1)


def _completed(task_id: str, description: str) -> Task:
    return Task(
        task_id=task_id, description=description, status="completed", result=RESULT
    )


async def test_posted_text_is_processed_and_streamed(capfire: CaptureLogfire) -> None:
    model = RecordingModel()
    scripted = CreateTaskModel()
    server = create_server()
    app = _client_app(server, scripted)
    with tolerate_unclosed_push_stream():
        async with (
            _event_agent(server, model),
            serving(app) as served,
            served.events() as stream,
        ):
            posted = await served.post_task({"text": TEXT})
            event = await stream.next_event()
            task_id = STRINGS.validate_json(posted.content)["task_id"]
            fetched = await served.http.get(f"/tasks/{task_id}")
    assert STRINGS.validate_json(posted.content)["reply"] == REPLY
    assert task_id == _created_task_id(capfire, "client")
    assert scripted.prompts == [TEXT]
    assert model.prompts == [TEXT]
    assert event["id"] == task_id
    assert Task.model_validate_json(event["data"]) == _completed(task_id, TEXT)
    assert Task.model_validate_json(fetched.content) == _completed(task_id, TEXT)
    _assert_flow(capfire, task_id)


async def test_timer_task_is_processed_and_streamed_without_input(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()

    async def gated_sleep(_delay: float) -> None:
        _ = await gate.wait()

    monkeypatch.setattr("mcp_harness.mcp_server.timer.sleep", gated_sleep)
    model = RecordingModel()
    scripted = CreateTaskModel()
    server = create_server(autonomous_delay_seconds=30)
    app = _client_app(server, scripted)
    with tolerate_unclosed_push_stream():
        async with (
            _event_agent(server, model),
            serving(app) as served,
            served.events() as stream,
        ):
            gate.set()
            event = await stream.next_event()
    task_id = _created_task_id(capfire, "timer")
    assert scripted.prompts == []
    assert model.prompts == [AUTONOMOUS_DESCRIPTION]
    assert event["id"] == task_id
    assert Task.model_validate_json(event["data"]) == _completed(
        task_id, AUTONOMOUS_DESCRIPTION
    )
    _assert_flow(capfire, task_id)
