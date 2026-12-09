"""A Task on the MCP server over Streamable HTTP: its bound and its hand-backs."""

import asyncio
from typing import Final

import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire

from mcp_harness.contract import TASK_CREATED, Session, TaskCreated, task_created_from
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, listen
from tests.spans import error_records, exception_types, logs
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
TIMED_OUT = "task timed out {task_id}"
HAND_BACK_SPANS: Final = ("tools/call ", "MCP send tools/call ")


def propagated_context_records(capfire: CaptureLogfire) -> list[str]:
    return [
        span.name
        for span in capfire.exporter.exported_spans
        if span.name.startswith("Found propagated context")
    ]


def error_log_records(capfire: CaptureLogfire) -> list[str]:
    return [
        span.name
        for span in error_records(capfire)
        if span.attributes is not None
        and span.attributes.get("logfire.span_type") == "log"
    ]


async def test_a_task_without_a_hand_back_fails_at_the_bound(
    capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
) -> None:
    mcp = RestartableMcpServer()
    await mcp.start(
        create_server(result_timeout_seconds=BOUND_SECONDS).http_app(path="/mcp")
    )
    try:
        async with Session.http(mcp.url) as client:
            task = await start_task(client)
            final = await ended(task)
    finally:
        await mcp.stop()

    [created] = logs(capfire, CREATED)
    [timed_out] = logs(capfire, TIMED_OUT)
    assert final.status == "completed"
    assert outcome_of(final).is_error is True
    assert outcome_of(final).text == "no result within 0.5s"
    assert created.attributes is not None
    assert created.attributes["task_id"] == task.task_id
    assert timed_out.attributes is not None
    assert timed_out.attributes["task_id"] == task.task_id
    assert timed_out.attributes["logfire.level_num"] == WARN
    assert created.start_time is not None
    assert timed_out.start_time is not None
    assert created.start_time < timed_out.start_time
    assert error_records(capfire) == []
    assert [r.getMessage() for r in caplog.records if r.levelno >= 40] == []
    assert propagated_context_records(capfire) == []


async def test_a_second_hand_back_is_a_tool_error_result(
    capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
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
    assert [r.getMessage() for r in caplog.records if r.levelno >= 40] == []
    assert propagated_context_records(capfire) == []
