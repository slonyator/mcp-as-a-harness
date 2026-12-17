"""The event agent keeps working across an MCP server restart, with no error.

The MCP server is real: Streamable HTTP on a loopback port, stopped and started
again under the running event agent, wired as its entry point wires it.
"""

from typing import Final

import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode

from mcp_harness import telemetry
from mcp_harness.contract import (
    PROTOCOL_ERROR,
    Session,
    Subscription,
)
from mcp_harness.server_agent import __main__ as entry
from tests.conftest import collect, tolerate_unclosed_push_stream
from tests.spans import error_records, exception_types, is_error, logs, span_context
from tests.support.client import WARN, logged_task_ids, wait_for_logs
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import (
    RecordingModel,
    event_agent,
    started,
    wait_for_completed,
    wait_for_pending,
)

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]

EVENT_TASK: Final = "event agent task {task_id}"
STREAM: Final = "MCP send events/stream task.created"
GAP: Final = "event stream has a gap {event_type}"


def stream_spans(capfire: CaptureLogfire, name: str) -> list[ReadableSpan]:
    """The finished spans called `name`."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name == name
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]


async def test_a_server_restart_under_the_event_agent_is_a_warning(
    capfire: CaptureLogfire,
) -> None:
    with (
        telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with (
            RestartableMcpServer() as mcp,
            event_agent(mcp, RecordingModel().worker()),
        ):
            await wait_for_logs(capfire, "subscribed to {event_type}", 1)
            first = await started(mcp, "Before the restart.")
            await wait_for_completed(capfire, first)
            await wait_for_logs(capfire, EVENT_TASK, 1)
            await mcp.stop()
            await mcp.start()
            await wait_for_pending(capfire, STREAM, 2)
            await wait_for_logs(capfire, GAP, 1)
            task_id = await started(mcp, "After the restart.")
            await wait_for_completed(capfire, task_id)
            await wait_for_logs(capfire, EVENT_TASK, 2)
    [lost] = [
        span
        for span in stream_spans(capfire, STREAM)
        if (span.attributes or {}).get("rpc.response.status_code") == "-32000"
    ]
    [gap] = logs(capfire, GAP)
    assert (gap.attributes or {}).get("event_type") == "task.created"
    assert (gap.attributes or {}).get("logfire.level_num") == WARN
    assert error_records(capfire) == []
    assert (lost.attributes or {}).get("logfire.level_num") == WARN
    assert lost.status.status_code is StatusCode.UNSET
    assert exception_types(lost) == []
    assert logged_task_ids(capfire, "task completed {task_id}") == [first, task_id]
    roots = logs(capfire, EVENT_TASK)
    assert [(root.attributes or {}).get("task_id") for root in roots] == [
        first,
        task_id,
    ]
    assert all(root.parent is None for root in roots)
    traces = {span_context(root).trace_id for root in roots}
    assert len(traces) == 2
    [reopened] = [span for span in stream_spans(capfire, STREAM) if span is not lost]
    assert span_context(reopened).trace_id not in traces


async def test_an_unknown_event_on_the_stream_stays_an_error(
    capfire: CaptureLogfire,
) -> None:
    with (
        telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with (
            RestartableMcpServer() as mcp,
            Session.http(mcp.url, EventsClientExtension()) as client,
        ):
            with pytest.raises(PROTOCOL_ERROR):
                _ = await collect(Subscription.open(client, "no.such.event"), 1)
    [span] = stream_spans(capfire, "MCP send events/stream no.such.event")
    assert is_error(span)
    assert span.status.status_code is StatusCode.ERROR
    assert (span.attributes or {}).get("rpc.response.status_code") == "-32023"
