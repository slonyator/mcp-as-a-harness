"""A client without the Tasks extension gets the result a Task client gets."""

import asyncio

import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from logfire.testing import CaptureLogfire
from opentelemetry.trace import SpanKind

from mcp_harness.contract import PROCESS_TASK, Payload, TaskCreated
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT
from tests.spans import error_records, exception_types, logs
from tests.support.tasks import (
    RESULT,
    TEXT,
    ended,
    hand_back_failure,
    outcome_of,
    result_of,
    served,
    start_task,
    text_of,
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


async def test_a_plain_call_over_http_nobody_answers_records_no_server_error(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=0.2)
    async with served(server) as (worker, _):
        plain = Client(StreamableHttpTransport(worker.transport.url), mode="legacy")
        async with plain:
            timed_out = await plain.call_tool(
                PROCESS_TASK, Payload.process(TEXT), raise_on_error=False
            )

    assert timed_out.is_error is True
    assert text_of(timed_out) == "no result within 0.2s"
    assert len(logs(capfire, "task timed out {task_id}")) == 1
    assert [
        span for span in error_records(capfire) if span.kind is not SpanKind.CLIENT
    ] == []
    assert all(exception_types(span) == [] for span in error_records(capfire))


async def test_a_plain_call_over_http_a_worker_fails_records_no_server_error(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with served(server) as (worker, heard):
        plain = Client(StreamableHttpTransport(worker.transport.url), mode="legacy")
        async with plain:
            calling = asyncio.create_task(
                plain.call_tool(
                    PROCESS_TASK, Payload.process(TEXT), raise_on_error=False
                )
            )
            [occurrence] = await heard.wait_for(1)
            _ = await hand_back_failure(worker, occurrence.event_id, "gave up")
            failed = await asyncio.wait_for(calling, EVENT_TIMEOUT)

    assert failed.is_error is True
    assert text_of(failed) == "gave up"
    assert len(logs(capfire, "task errored {task_id}")) == 1
    assert [
        span for span in error_records(capfire) if span.kind is not SpanKind.CLIENT
    ] == []
    assert all(exception_types(span) == [] for span in error_records(capfire))
