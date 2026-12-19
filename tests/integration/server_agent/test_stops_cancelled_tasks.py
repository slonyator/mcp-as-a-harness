"""The event agent stops on a cancelled Task and goes on with the next one.

The MCP server is real: Streamable HTTP on a loopback port. The event agent is
wired as its entry point wires it, with its expected outcomes installed, over a
connection the test counts.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Literal

import logfire
import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from logfire.testing import CaptureLogfire

from mcp_harness import telemetry
from mcp_harness.contract import Session
from mcp_harness.mcp_server import Instance
from mcp_harness.server_agent import __main__ as entry
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import error_records, logs
from tests.support.client import wait_for_logs
from tests.support.hand_backs import HandBackRecorder
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import (
    RESULT,
    HeldModel,
    WorkerConnections,
    event_agent,
)
from tests.support.tasks import ended, outcome_of, start_task
from tests.support.unreachable import Unanswered

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]

SUBSCRIBED = "subscribed to {event_type}"
STOPPED = "task stopped {task_id}"


@pytest.fixture(name="instrumented")
def instrument_pydantic_ai(monkeypatch: pytest.MonkeyPatch) -> None:
    """Turn on the Pydantic AI instrumentation the entry point turns on."""
    monkeypatch.setattr("pydantic_ai.Agent._instrument_default", False)
    logfire.instrument_pydantic_ai()


@dataclass(frozen=True, slots=True)
class Stack:
    """A running event agent over a server that records its hand-backs."""

    client: Client[StreamableHttpTransport]
    model: HeldModel
    recorder: HandBackRecorder
    unanswered: Unanswered
    connections: WorkerConnections


@asynccontextmanager
async def stack(capfire: CaptureLogfire, model: HeldModel) -> AsyncGenerator[Stack]:
    server = Instance.create()
    recorder = HandBackRecorder()
    unanswered = Unanswered()
    server.add_middleware(recorder)
    server.add_middleware(unanswered)
    connections = WorkerConnections()
    with (
        telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(server.http_app(path="/mcp"))
            async with (
                event_agent(mcp, model.worker(), connections),
                Session.http(mcp.url) as client,
            ):
                await wait_for_logs(capfire, SUBSCRIBED, 2)
                yield Stack(client, model, recorder, unanswered, connections)


@pytest.mark.usefixtures("instrumented")
@pytest.mark.parametrize("stage", ["selection", "skill read", "run"])
async def test_a_stop_leaves_the_session_in_use(
    capfire: CaptureLogfire, stage: Literal["selection", "skill read", "run"]
) -> None:
    model = HeldModel("selection" if stage == "selection" else "run")
    async with stack(capfire, model) as s:
        if stage == "skill read":
            s.unanswered.hold("skills/get")
        first = await start_task(s.client, "First.")
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await (
                s.unanswered.held if stage == "skill read" else model.entered
            ).wait()
        await first.cancel()
        await wait_for_logs(capfire, STOPPED, 1)
        model.release.set()
        s.unanswered.release()
        second = await start_task(s.client, "Second.")
        completed = await ended(second)
    assert outcome_of(completed).structured_content == RESULT
    assert len(s.connections.clients) == 1
    assert logs(capfire, "MCP connection lost") == []
    assert logs(capfire, "MCP connection reopened") == []
    assert error_records(capfire) == []
    assert s.recorder.for_task(first.task_id) == []
    assert s.recorder.for_task(second.task_id) == ["complete_task"]
    assert len(logs(capfire, STOPPED)) == 1


async def test_a_sent_hand_back_is_not_retried_or_awaited(
    capfire: CaptureLogfire,
) -> None:
    model = HeldModel()
    async with stack(capfire, model) as s:
        first = await start_task(s.client, "First.")
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await model.entered.wait()
        s.recorder.hold()
        model.release.set()
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await s.recorder.held.wait()
        await first.cancel()
        await wait_for_logs(capfire, STOPPED, 1)
        s.recorder.release()
        second = await start_task(s.client, "Second.")
        completed = await ended(second)
        stopped = await ended(first)
    assert stopped.status == "cancelled"
    assert outcome_of(completed).structured_content == RESULT
    assert s.recorder.for_task(first.task_id) == ["complete_task"]
    assert len(logs(capfire, STOPPED)) == 1
    for template in (
        "hand-back rejected {task_id}",
        "hand-back failed {task_id}",
        "hand-back errored {task_id}",
    ):
        assert logs(capfire, template) == []
    assert len(s.connections.clients) == 1
    assert error_records(capfire) == []
