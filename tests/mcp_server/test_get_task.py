import pytest
from pydantic import BaseModel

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


class _Schema(BaseModel):
    properties: dict[str, object]
    required: list[str]


class _Advertised(BaseModel):
    output_schema: _Schema | None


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


async def test_get_task_advertises_the_task_schema() -> None:
    async with connect(create_server()) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}

    advertised = _Advertised.model_validate_json(
        tools[GET_TASK].model_dump_json(include={"output_schema"})
    )
    assert advertised.output_schema is not None
    assert set(advertised.output_schema.properties) == {
        "task_id",
        "description",
        "status",
        "result",
    }
    assert set(advertised.output_schema.required) == {
        "task_id",
        "description",
        "status",
    }
