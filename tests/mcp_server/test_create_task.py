import asyncio
import re

import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.contract import (
    CREATE_TASK,
    TASK_CREATED,
    TaskCreated,
    create_task_arguments,
    task_created_from,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect, listen

pytestmark = pytest.mark.asyncio


async def test_create_task_emits_task_created() -> None:
    async with connect(create_server()) as client:
        received = await listen(client, TASK_CREATED, count=2)
        first = task_from_result(
            await client.call_tool(CREATE_TASK, create_task_arguments("Some text."))
        )
        second = task_from_result(
            await client.call_tool(CREATE_TASK, create_task_arguments("Other text."))
        )
        occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)

    assert [o.event_id for o in occurrences] == [first.task_id, second.task_id]
    assert task_created_from(occurrences[0]) == TaskCreated(task_id=first.task_id)
    assert first.status == "pending"
    assert first.result is None
    assert first.description == "Some text."
    assert re.fullmatch(r"[0-9a-f]{32}", first.task_id)


async def test_create_task_logs_creation(capfire: CaptureLogfire) -> None:
    async with connect(create_server()) as client:
        task = task_from_result(
            await client.call_tool(CREATE_TASK, create_task_arguments("Some text."))
        )

    logs = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == "task created {task_id} source={source}"
    ]
    assert len(logs) == 1
    attributes = logs[0].attributes
    assert attributes is not None
    assert attributes["task_id"] == task.task_id
    assert attributes["source"] == "client"
    assert attributes["logfire.msg"] == f"task created {task.task_id} source=client"
