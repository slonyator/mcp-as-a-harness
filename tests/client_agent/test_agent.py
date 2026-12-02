import asyncio

import pytest

from mcp_harness.client_agent.agent import create_agent, handle_input
from mcp_harness.contract import GET_TASK, get_task_arguments, task_from_result
from mcp_harness.mcp_server import create_server
from tests.client_agent.support import CreateTaskModel
from tests.conftest import EVENT_TIMEOUT, connect

pytestmark = pytest.mark.asyncio


async def test_concurrent_submissions_each_get_their_own_task_id() -> None:
    server = create_server()
    both_prompted = asyncio.Barrier(2)

    async def rendezvous(_prompt: str) -> None:
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await both_prompted.wait()

    scripted = CreateTaskModel(rendezvous)
    agent = create_agent(server, scripted.model)
    async with agent, connect(server) as observer:
        first, second = await asyncio.gather(
            handle_input(agent, "First text."), handle_input(agent, "Second text.")
        )
        descriptions = [
            task_from_result(
                await observer.call_tool(GET_TASK, get_task_arguments(sub.task_id))
            ).description
            for sub in (first, second)
        ]
    assert first.task_id != second.task_id
    assert descriptions == ["First text.", "Second text."]


async def test_the_first_created_task_wins_when_the_model_creates_several() -> None:
    server = create_server()
    agent = create_agent(server, CreateTaskModel(calls=2).model)
    async with agent, connect(server) as observer:
        submission = await handle_input(agent, "Some text.")
        task = task_from_result(
            await observer.call_tool(GET_TASK, get_task_arguments(submission.task_id))
        )
    assert task.description == "Some text."
