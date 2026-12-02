from collections.abc import AsyncGenerator
from typing import final

import pytest
from starlette.exceptions import HTTPException

from mcp_harness.client_agent.agent import create_agent
from mcp_harness.client_agent.dependencies import (
    AppRequest,
    AppState,
    get_agent,
    get_completions,
    get_streams,
    get_tasks,
)
from mcp_harness.client_agent.listener import ListenerStoppedError
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.contract import Task
from mcp_harness.mcp_server import create_server

DONE = Task(task_id="t", description="d", status="pending")


@final
class FakeTasks:
    def __init__(self, completed: list[Task], *, stopped: bool = False) -> None:
        self.completed = completed
        self.stopped = stopped

    async def get(self, task_id: str) -> Task:
        return Task(task_id=task_id, description="d", status="pending")

    async def completions(self) -> AsyncGenerator[Task]:
        if self.stopped:
            raise ListenerStoppedError
        return self.stream()

    async def stream(self) -> AsyncGenerator[Task]:
        for task in self.completed:
            yield task


def app_state(tasks: FakeTasks | None = None) -> AppState:
    return {
        "agent": create_agent(create_server(), "test"),
        "tasks": tasks or FakeTasks([]),
        "streams": OpenStreams(),
    }


def request_of(state: AppState) -> AppRequest:
    scope: dict[str, str | AppState] = {"type": "http", "state": state}
    return AppRequest(scope)


class TestGetAgent:
    def test_returns_the_agent_the_lifespan_entered(self) -> None:
        state = app_state()

        assert get_agent(request_of(state)) is state["agent"]


class TestGetTasks:
    def test_returns_the_task_access_the_lifespan_connected(self) -> None:
        state = app_state()

        assert get_tasks(request_of(state)) is state["tasks"]


class TestGetStreams:
    def test_returns_the_registry_that_ends_streams_on_shutdown(self) -> None:
        state = app_state()

        assert get_streams(request_of(state)) is state["streams"]


class TestGetCompletions:
    @pytest.mark.asyncio
    async def test_returns_the_completions_followed_from_now(self) -> None:
        tasks = FakeTasks([DONE])

        completions = await get_completions(tasks, OpenStreams())

        assert [task async for task in completions] == [DONE]

    @pytest.mark.asyncio
    async def test_ends_the_completions_when_the_streams_are_closed(self) -> None:
        streams = OpenStreams()
        streams.close()

        completions = await get_completions(FakeTasks([DONE]), streams)

        assert [task async for task in completions] == []

    @pytest.mark.asyncio
    async def test_refuses_with_503_when_the_listener_stopped(self) -> None:
        refusal: list[HTTPException] = []

        try:
            _ = await get_completions(FakeTasks([], stopped=True), OpenStreams())
        except HTTPException as error:
            refusal.append(error)

        assert [(error.status_code, error.detail) for error in refusal] == [
            (503, "Completion listener stopped")
        ]
