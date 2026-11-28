import pytest

from mcp_harness.contract import COMPLETE_TASK, CREATE_TASK, GET_TASK
from mcp_harness.mcp_server import create_server
from tests.conftest import connect

pytestmark = pytest.mark.asyncio


async def test_list_tools_is_exactly_three() -> None:
    async with connect(create_server()) as client:
        tools = await client.list_tools()

    assert len(tools) == 3
    assert {tool.name for tool in tools} == {CREATE_TASK, GET_TASK, COMPLETE_TASK}
