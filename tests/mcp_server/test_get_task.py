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


async def test_get_task_advertises_the_task_schema() -> None:
    async with connect(create_server()) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}

    advertised = tools[GET_TASK].model_dump_json(include={"output_schema"})
    expected = tools[CREATE_TASK].model_dump_json(include={"output_schema"})
    assert advertised == expected
    assert '"task_id"' in advertised
