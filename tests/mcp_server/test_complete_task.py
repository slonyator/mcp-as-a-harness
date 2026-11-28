import asyncio

import pytest
from fastmcp.exceptions import ToolError
from logfire.testing import CaptureLogfire

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    GET_TASK,
    TASK_COMPLETED,
    TaskCompleted,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    get_task_arguments,
    task_completed_from,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, connect, listen

pytestmark = pytest.mark.asyncio

RESULT_ONE = TaskResult(summary="One sentence.", keywords=["x", "y", "z"])
RESULT_TWO = TaskResult(summary="Another one.", keywords=["p", "q", "r"])


async def _create(client: InMemoryClient, description: str = "text") -> str:
    task = task_from_result(
        await client.call_tool(CREATE_TASK, create_task_arguments(description))
    )
    return task.task_id


async def test_complete_task_emits_once_first_result_wins() -> None:
    async with connect(create_server()) as client:
        first_id = await _create(client)
        sentinel_id = await _create(client)
        received = await listen(client, TASK_COMPLETED, count=2)

        first = task_from_result(
            await client.call_tool(
                COMPLETE_TASK, complete_task_arguments(first_id, RESULT_ONE)
            )
        )
        repeat = task_from_result(
            await client.call_tool(
                COMPLETE_TASK, complete_task_arguments(first_id, RESULT_TWO)
            )
        )
        _ = await client.call_tool(
            COMPLETE_TASK, complete_task_arguments(sentinel_id, RESULT_ONE)
        )
        fetched = task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(first_id))
        )
        occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)

    assert first.status == "completed"
    assert first.result == RESULT_ONE
    assert repeat == first
    assert fetched == first
    assert [o.event_id for o in occurrences] == [first_id, sentinel_id]
    assert task_completed_from(occurrences[0]) == TaskCompleted(task_id=first_id)


async def test_complete_task_unknown_id_raises_tool_error() -> None:
    async with connect(create_server()) as client:
        with pytest.raises(ToolError, match="does-not-exist"):
            _ = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments("does-not-exist", RESULT_ONE)
            )


@pytest.mark.parametrize(
    "keywords",
    [["a", "b"], ["a", "b", "c", "d"]],
    ids=["two_keywords", "four_keywords"],
)
async def test_complete_task_rejects_invalid_result(keywords: list[str]) -> None:
    async with connect(create_server()) as client:
        task_id = await _create(client)
        result: dict[str, object] = {"summary": "s", "keywords": keywords}
        arguments: dict[str, object] = {"task_id": task_id, "result": result}
        with pytest.raises(ToolError):
            _ = await client.call_tool(COMPLETE_TASK, arguments)
        stored = task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(task_id))
        )
        completed = task_from_result(
            await client.call_tool(
                COMPLETE_TASK, complete_task_arguments(task_id, RESULT_ONE)
            )
        )

    assert stored.status == "pending"
    assert stored.result is None
    assert completed.result == RESULT_ONE


async def test_complete_task_logs_once(capfire: CaptureLogfire) -> None:
    async with connect(create_server()) as client:
        task_id = await _create(client)
        _ = await client.call_tool(
            COMPLETE_TASK, complete_task_arguments(task_id, RESULT_ONE)
        )
        _ = await client.call_tool(
            COMPLETE_TASK, complete_task_arguments(task_id, RESULT_TWO)
        )

    logs = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == "task completed {task_id}"
    ]
    assert len(logs) == 1
    attributes = logs[0].attributes
    assert attributes is not None
    assert attributes["task_id"] == task_id
    assert attributes["logfire.msg"] == f"task completed {task_id}"
