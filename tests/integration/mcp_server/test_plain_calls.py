"""A client without the Tasks extension gets the result a Task client gets."""

import asyncio

import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from logfire.testing import CaptureLogfire

from mcp_harness.contract import PROCESS_TASK, Payload, TaskCreated
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT
from tests.spans import error_records, logs
from tests.support.tasks import (
    RESULT,
    TEXT,
    ended,
    outcome_of,
    result_of,
    served,
    start_task,
    work_off,
)

pytestmark = [
    pytest.mark.asyncio,
]


async def test_a_plain_call_over_http_returns_the_result_a_task_call_gets(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with served(server) as (worker, heard):
        plain = Client(StreamableHttpTransport(worker.transport.url), mode="legacy")
        async with plain:
            listed = await plain.list_tools()
            calling = asyncio.create_task(
                plain.call_tool(PROCESS_TASK, Payload.process(TEXT))
            )
            task = await start_task(worker)
            occurrences = await heard.wait_for(2)
            await work_off(worker, occurrences)
            called = await asyncio.wait_for(calling, EVENT_TIMEOUT)
            final_state = await ended(task)

    assert [tool.name for tool in listed] == [PROCESS_TASK]
    assert [TaskCreated.parse(each).description for each in occurrences] == [TEXT] * 2
    assert called.is_error is False
    assert result_of(called) == RESULT
    assert outcome_of(final_state).structured_content == RESULT
    assert len(logs(capfire, "task completed {task_id}")) == 1 + 1
    assert error_records(capfire) == []
