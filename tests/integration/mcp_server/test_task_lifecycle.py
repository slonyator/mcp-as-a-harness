"""A Task on the MCP server over Streamable HTTP: its bound and its hand-backs."""

import asyncio
from typing import Final

import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire

from mcp_harness.contract import TASK_CREATED, Session, TaskCreated, task_created_from
from tests.conftest import EVENT_TIMEOUT, listen
from tests.spans import error_records, exception_types
from tests.support.http_server import RestartableMcpServer
from tests.support.tasks import (
    RESULT,
    TEXT,
    ended,
    hand_back,
    hand_back_failure,
    outcome_of,
    start_task,
    text_of,
)

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]
BOUND_SECONDS: Final = 0.5
WARN: Final = 13
CREATED = "task created {task_id}"
HAND_BACK_SPANS: Final = ("tools/call ", "MCP send tools/call ")


def error_log_records(capfire: CaptureLogfire) -> list[str]:
    return [
        span.name
        for span in error_records(capfire)
        if span.attributes is not None
        and span.attributes.get("logfire.span_type") == "log"
    ]


async def test_a_second_hand_back_is_a_tool_error_result(
    capfire: CaptureLogfire,
) -> None:
    async with (
        RestartableMcpServer() as mcp,
        Session.http(mcp.url, EventsClientExtension()) as listener,
        Session.http(mcp.url) as client,
    ):
        received = await listen(listener, TASK_CREATED)
        task = await start_task(client)
        [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
        first = await hand_back(client, task.task_id)
        second = await hand_back(client, task.task_id)
        failed = await hand_back_failure(client, task.task_id, "too late")
        final = await ended(task)

    rejected = error_records(capfire)
    assert task_created_from(occurrence) == TaskCreated(
        task_id=task.task_id, description=TEXT
    )
    assert first.is_error is False
    assert [second.is_error, failed.is_error] == [True, True]
    assert [text_of(second), text_of(failed)] == [
        f"task {task.task_id} is not waiting"
    ] * 2
    assert final.status == "completed"
    assert outcome_of(final).structured_content == RESULT
    assert rejected
    assert all(span.name.startswith(HAND_BACK_SPANS) for span in rejected)
    assert [exception_types(span) for span in rejected] == [[]] * len(rejected)
    assert error_log_records(capfire) == []
