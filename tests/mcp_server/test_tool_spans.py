"""What the MCP server records for its tool calls."""

import logging

import pytest
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    GET_TASK,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    get_task_arguments,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import connect
from tests.spans import exception_types, server_span

pytestmark = pytest.mark.asyncio


def _stacktraces(span: ReadableSpan) -> str:
    return "".join(
        str(event.attributes["exception.stacktrace"])
        for event in span.events
        if event.name == "exception" and event.attributes is not None
    )


def _error_logs(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The messages of the error logs, FastMCP's included."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.ERROR
    ]


async def test_an_unknown_task_is_not_a_server_error(
    capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
) -> None:
    async with connect(create_server()) as client:
        with pytest.raises(ToolError) as raised:
            _ = await client.call_tool(GET_TASK, get_task_arguments("nope"))

    span = server_span(capfire, f"tools/call {GET_TASK}")
    assert str(raised.value) == "Unknown task_id: nope"
    assert exception_types(span) == []
    assert _error_logs(caplog) == []


async def test_completing_an_unknown_task_records_an_exception(
    capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
) -> None:
    result = TaskResult(summary="One sentence.", keywords=["x", "y", "z"])
    async with connect(create_server()) as client:
        with pytest.raises(ToolError) as raised:
            _ = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments("nope", result)
            )

    assert str(raised.value) == "Unknown task_id: nope"

    span = server_span(capfire, f"tools/call {COMPLETE_TASK}")
    assert exception_types(span) == ["fastmcp.exceptions.ToolError"]
    assert _error_logs(caplog) == ["Error calling tool 'complete_task'"]


async def test_an_unexpected_tool_failure_records_an_exception(
    capfire: CaptureLogfire,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def broken_emit(*_args: object, **_kwargs: object) -> None:
        msg = "event bus down"
        raise RuntimeError(msg)

    monkeypatch.setattr(EventsExtension, "emit", broken_emit)
    async with connect(create_server()) as client:
        with pytest.raises(ToolError, match="event bus down"):
            _ = await client.call_tool(CREATE_TASK, create_task_arguments("text"))

    span = server_span(capfire, f"tools/call {CREATE_TASK}")
    # FastMCP records its ToolError wrapper; the cause is in the stack trace.
    assert exception_types(span) == ["fastmcp.exceptions.ToolError"]
    assert "RuntimeError: event bus down" in _stacktraces(span)
    assert _error_logs(caplog) == ["Error calling tool 'create_task'"]
