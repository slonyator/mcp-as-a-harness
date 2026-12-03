import asyncio
from contextlib import aclosing

import pytest

from mcp_harness.client_agent.agent import create_agent
from mcp_harness.client_agent.broadcast import Completions
from mcp_harness.client_agent.connection import EventsConnection, open_events_connection
from mcp_harness.client_agent.dependencies import (
    AppRequest,
    AppState,
    get_agent,
    get_completions,
    get_source,
    open_stream,
)
from mcp_harness.client_agent.gateway import McpCompletionSource
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.support.completions import ScriptedServer


def app_state() -> AppState:
    return {
        "agent": create_agent(create_server(), "test"),
        "source": McpCompletionSource(
            EventsConnection(lambda: connect(create_server()), attempts=1)
        ),
        "completions": Completions(),
    }


def request_of(state: AppState) -> AppRequest:
    scope: dict[str, str | AppState] = {"type": "http", "state": state}
    return AppRequest(scope)


class TestGetAgent:
    def test_returns_the_agent_the_lifespan_entered(self) -> None:
        state = app_state()

        assert get_agent(request_of(state)) is state["agent"]


class TestGetSource:
    def test_returns_the_source_the_lifespan_built(self) -> None:
        state = app_state()

        assert get_source(request_of(state)) is state["source"]


class TestGetCompletions:
    def test_returns_the_completions_the_lifespan_runs(self) -> None:
        state = app_state()

        assert get_completions(request_of(state)) is state["completions"]


class TestOpenStream:
    @pytest.mark.asyncio
    async def test_returns_the_completions_followed_from_now(self) -> None:
        scripted = ScriptedServer()
        completions = Completions()
        with tolerate_unclosed_push_stream():
            async with (
                open_events_connection(
                    lambda: connect(scripted.mcp), attempts=1
                ) as events,
                completions.running(McpCompletionSource(events)),
            ):
                stream = await open_stream(completions)
                completed = await scripted.complete("t")

                async with asyncio.timeout(EVENT_TIMEOUT), aclosing(stream):
                    received = await anext(stream, None)

        assert received == completed
