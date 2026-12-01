"""End to end in process: client agent, MCP server and event agent on one server."""

import asyncio
from collections.abc import AsyncIterator, Callable
from functools import partial

import pytest
from fastmcp import FastMCP
from fastmcp_events import EventSubscription
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.agent import create_agent
from mcp_harness.client_agent.cli import run_cli
from mcp_harness.contract import TASK_COMPLETED, subscribe
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.timer import AUTONOMOUS_DESCRIPTION
from mcp_harness.server_agent.consumer import consume
from tests.client_agent.support import REPLY, CreateTaskModel, Output
from tests.conftest import (
    EVENT_TIMEOUT,
    connect,
    tolerate_unclosed_push_stream,
    wait_until_active,
)
from tests.server_agent.helpers import RESULT, RecordingModel, connect_agent, logs

pytestmark = pytest.mark.asyncio

TEXT = "MCP lets agents share tools, events and skills through one server."
DISPLAYED = "keywords: "
type Lines = Callable[[EventSubscription], AsyncIterator[str]]

_CREATED = "task created {task_id} source={source}"
_RECEIVED = "event received {event_type} {task_id}"
_SKILL = "skill loaded {skill_uri} for {task_id}"
_RUN = "agent run {task_id}"
_COMPLETED = "task completed {task_id}"
_DISPLAY = "task result {task_id}"
_FLOW = (_CREATED, _RECEIVED, _SKILL, _RUN, _COMPLETED, _DISPLAY)


def _display(task_id: str) -> str:
    keywords = ", ".join(RESULT.keywords)
    return (
        f"task {task_id} completed\nsummary: {RESULT.summary}\nkeywords: {keywords}\n"
    )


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


async def _one_line(
    output: Output, subscription: EventSubscription
) -> AsyncIterator[str]:
    await wait_until_active(subscription)
    yield f"{TEXT}\n"
    await output.wait_for(DISPLAYED)


async def _no_input(
    output: Output, gate: asyncio.Event, subscription: EventSubscription
) -> AsyncIterator[str]:
    await wait_until_active(subscription)
    gate.set()
    await output.wait_for(DISPLAYED)
    yield "\n"


async def _run(
    server: FastMCP[None],
    model: RecordingModel,
    scripted: CreateTaskModel,
    output: Output,
    lines: Lines,
) -> None:
    ready = asyncio.Event()
    async with connect_agent(server) as agent_client, connect(server) as user_client:
        consumer = asyncio.create_task(
            consume(agent_client, model.agent(), ready=ready)
        )
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await ready.wait()
        agent = create_agent(server, "test")
        subscription = subscribe(user_client, TASK_COMPLETED)
        with agent.override(model=scripted.model):
            async with asyncio.timeout(EVENT_TIMEOUT), agent:
                await run_cli(
                    agent, user_client, subscription, lines(subscription), output
                )
        _ = consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer


def _assert_flow(capfire: CaptureLogfire, task_id: str) -> None:
    assert _flow(capfire) == [(template, task_id) for template in _FLOW]
    order = _order(capfire)
    assert order.index(_RECEIVED) < order.index(_SKILL) < order.index(_RUN)
    assert order.index(_RUN) < order.index(_COMPLETED)
    assert order.index(_RUN) < order.index(_DISPLAY)


async def test_client_input_is_processed_and_displayed(capfire: CaptureLogfire) -> None:
    model = RecordingModel()
    scripted = CreateTaskModel()
    output = Output()
    with tolerate_unclosed_push_stream():
        await _run(create_server(), model, scripted, output, partial(_one_line, output))
    task_id = _created_task_id(capfire, "client")
    assert scripted.prompts == [TEXT]
    assert model.prompts == [TEXT]
    reply = f"{REPLY}\n"
    assert output.getvalue() in {reply + _display(task_id), _display(task_id) + reply}
    _assert_flow(capfire, task_id)


async def test_timer_task_is_processed_and_displayed_without_input(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = asyncio.Event()

    async def gated_sleep(_delay: float) -> None:
        _ = await gate.wait()

    monkeypatch.setattr("mcp_harness.mcp_server.timer.sleep", gated_sleep)
    model = RecordingModel()
    scripted = CreateTaskModel()
    output = Output()
    server = create_server(autonomous_delay_seconds=30)
    with tolerate_unclosed_push_stream():
        await _run(server, model, scripted, output, partial(_no_input, output, gate))
    task_id = _created_task_id(capfire, "timer")
    assert scripted.prompts == []
    assert model.prompts == [AUTONOMOUS_DESCRIPTION]
    assert output.getvalue() == _display(task_id)
    _assert_flow(capfire, task_id)
