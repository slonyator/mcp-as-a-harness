import asyncio

import pytest

from mcp_harness.client_agent.agent import create_agent
from mcp_harness.client_agent.completions import Completions
from mcp_harness.client_agent.dependencies import (
    AppRequest,
    AppState,
    get_agent,
    get_completions,
    get_source,
    open_stream,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT
from tests.support.completion_source import InMemoryCompletionSource


def app_state() -> AppState:
    return {
        "agent": create_agent(create_server(), "test"),
        "source": InMemoryCompletionSource(),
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
        source = InMemoryCompletionSource()
        completions = Completions()
        async with completions.running(source):
            stream = await open_stream(completions)
            completed = source.complete("t")

            async with asyncio.timeout(EVENT_TIMEOUT):
                received = await anext(stream, None)

        assert received == completed
