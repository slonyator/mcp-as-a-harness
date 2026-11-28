import pytest
from fastmcp.exceptions import ToolError

from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    create_task_arguments,
    get_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import connect

pytestmark = pytest.mark.asyncio


async def test_get_task_returns_created_task() -> None:
    async with connect(create_server()) as client:
        created = task_from_result(
            await client.call_tool(CREATE_TASK, create_task_arguments("write report"))
        )
        fetched = task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(created.task_id))
        )
        again = task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(created.task_id))
        )

    assert fetched == created
    assert again == created
    assert created.status == "pending"
    assert created.result is None


async def test_get_task_unknown_id_raises_tool_error() -> None:
    async with connect(create_server()) as client:
        with pytest.raises(ToolError, match="does-not-exist"):
            _ = await client.call_tool(GET_TASK, get_task_arguments("does-not-exist"))
