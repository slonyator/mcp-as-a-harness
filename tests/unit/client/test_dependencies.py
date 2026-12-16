import asyncio

import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.client.broadcast import Waits
from mcp_harness.client.dependencies import (
    Provider,
    State,
    StateRequest,
)
from mcp_harness.client.gateway import Snapshot, TaskServer
from mcp_harness.client.tasks import Agent
from mcp_harness.contract import Session
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, connect
from tests.support.client import FastPolls, request_link
from tests.support.tasks import RESULT, TEXT, hand_back_when_waiting


def app_state() -> State:
    return {
        "agent": Agent(Instance.create(), "test"),
        "server": TaskServer(Session(lambda: connect(Instance.create()), attempts=1)),
        "waits": Waits(),
    }


def request_of(state: State) -> StateRequest:
    scope: dict[str, str | State] = {"type": "http", "state": state}
    return StateRequest(scope)


class TestAgent:
    def test_returns_the_agent_the_lifespan_entered(self) -> None:
        state = app_state()

        assert Provider.agent(request_of(state)) is state["agent"]


class TestTaskServer:
    def test_returns_the_server_the_lifespan_built(self) -> None:
        state = app_state()

        assert Provider.task_server(request_of(state)) is state["server"]


class TestWaits:
    def test_returns_the_waits_the_lifespan_runs(self) -> None:
        state = app_state()

        assert Provider.waits(request_of(state)) is state["waits"]


class TestStream:
    @pytest.mark.asyncio
    async def test_returns_the_outcomes_published_from_now(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        waits = Waits()
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            waits.running(TaskServer(session, sleep=FastPolls())),
        ):
            stream = Provider.stream(waits)
            task_id = await waits.start(client, TEXT, request_link())
            await hand_back_when_waiting(client, capfire, task_id)
            async with asyncio.timeout(EVENT_TIMEOUT):
                received = await anext(stream, None)

        assert received == Snapshot(task_id=task_id, status="completed", result=RESULT)
