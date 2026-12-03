import asyncio
from contextlib import aclosing

import pytest

from mcp_harness.client.broadcast import Listener
from mcp_harness.client.dependencies import (
    State,
    StateRequest,
    get_agent,
    get_listener,
    get_task_server,
    open_stream,
)
from mcp_harness.client.events import Connection
from mcp_harness.client.gateway import TaskServer
from mcp_harness.client.tasks import Agent
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect
from tests.support.completions import ScriptedServer, started


def app_state() -> State:
    return {
        "agent": Agent(create_server(), "test"),
        "server": TaskServer(Connection(lambda: connect(create_server()), attempts=1)),
        "listener": Listener(),
    }


def request_of(state: State) -> StateRequest:
    scope: dict[str, str | State] = {"type": "http", "state": state}
    return StateRequest(scope)


class TestGetAgent:
    def test_returns_the_agent_the_lifespan_entered(self) -> None:
        state = app_state()

        assert get_agent(request_of(state)) is state["agent"]


class TestGetTaskServer:
    def test_returns_the_server_the_lifespan_built(self) -> None:
        state = app_state()

        assert get_task_server(request_of(state)) is state["server"]


class TestGetListener:
    def test_returns_the_completions_the_lifespan_runs(self) -> None:
        state = app_state()

        assert get_listener(request_of(state)) is state["listener"]


class TestOpenStream:
    @pytest.mark.asyncio
    async def test_returns_the_completions_followed_from_now(self) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener:
            stream = await open_stream(listener)
            completed = await scripted.complete("t")

            async with asyncio.timeout(EVENT_TIMEOUT), aclosing(stream):
                received = await anext(stream, None)

        assert received == completed
