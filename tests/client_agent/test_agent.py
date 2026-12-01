import asyncio

import pytest

from mcp_harness.client_agent.agent import create_agent, handle_input
from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    TASK_CREATED,
    get_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.client_agent.support import REPLY, CreateTaskModel
from tests.conftest import EVENT_TIMEOUT, connect, listen

pytestmark = pytest.mark.asyncio


async def test_function_model_creates_pending_task() -> None:
    server = create_server()
    async with connect(server) as client:
        created = await listen(client, TASK_CREATED)
        agent = create_agent(server, "test")
        scripted = CreateTaskModel()
        with agent.override(model=scripted.model):
            submission = await handle_input(agent, "Summarize this text.")
        (occurrence,) = await asyncio.wait_for(created, EVENT_TIMEOUT)
        result = await client.call_tool(
            GET_TASK, get_task_arguments(occurrence.event_id)
        )
        task = task_from_result(result)
    assert submission.reply == REPLY
    assert submission.task_id == task.task_id
    assert scripted.prompts == ["Summarize this text."]
    assert task.description == "Summarize this text."
    assert task.status == "pending"
    assert task.result is None


async def test_model_sees_only_create_task() -> None:
    agent = create_agent(create_server(), "test")
    scripted = CreateTaskModel()
    with agent.override(model=scripted.model):
        _ = await handle_input(agent, "Some text.")
    assert scripted.tool_names == [[CREATE_TASK], [CREATE_TASK]]
