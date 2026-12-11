"""The event agent keeps working across an MCP server restart, with no error.

The MCP server is real: Streamable HTTP on a loopback port, stopped and started
again under the running event agent, wired as its entry point wires it.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import partial
from typing import Final

import pytest
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode

from mcp_harness import telemetry
from mcp_harness.contract import (
    CREATE_TASK,
    PROTOCOL_ERROR,
    Session,
    create_task_arguments,
    subscribe,
    task_from_result,
)
from mcp_harness.server_agent import __main__ as entry
from mcp_harness.server_agent.events import Listener
from tests.conftest import EVENT_TIMEOUT, collect, tolerate_unclosed_push_stream
from tests.spans import error_records, exception_types, is_error
from tests.support.client import WARN, logged_task_ids, wait_for_logs
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import RecordingModel

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]

STREAM: Final = "MCP send events/stream task.created"
POLL_SECONDS: Final = 0.01


def stream_spans(
    capfire: CaptureLogfire, name: str, *, pending: bool
) -> list[ReadableSpan]:
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name == name
        and ((span.attributes or {}).get("logfire.span_type") == "pending_span")
        is pending
    ]


async def wait_for_streams(capfire: CaptureLogfire, count: int) -> None:
    """Wait until `count` task.created streams have been opened."""
    for _ in range(int(EVENT_TIMEOUT / POLL_SECONDS)):
        if len(stream_spans(capfire, STREAM, pending=True)) >= count:
            return
        await asyncio.sleep(POLL_SECONDS)
    msg = f"fewer than {count} task.created streams were opened"
    raise AssertionError(msg)


@asynccontextmanager
async def event_agent(mcp: RestartableMcpServer) -> AsyncGenerator[None]:
    """Run the event agent against `mcp` as its entry point does."""
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    session = Session(partial(Session.http, mcp.url, *extensions), attempts=1)

    async def listen() -> None:
        async with session:
            await Listener(session, RecordingModel().agent()).run()

    running = asyncio.create_task(listen())
    try:
        yield
    finally:
        _ = running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running


async def create_elsewhere(mcp: RestartableMcpServer, description: str) -> str:
    async with Session.http(mcp.url) as client:
        created = await client.call_tool(
            CREATE_TASK, create_task_arguments(description)
        )
    return task_from_result(created).task_id


async def test_a_server_restart_under_the_event_agent_is_a_warning(
    capfire: CaptureLogfire,
) -> None:
    with (
        telemetry.ExpectedOutcomes(entry.EXPECTED_OUTCOMES),
        tolerate_unclosed_push_stream(),
    ):
        async with RestartableMcpServer() as mcp, event_agent(mcp):
            await wait_for_logs(capfire, "subscribed to {event_type}", 1)
            await mcp.stop()
            await mcp.start()
            await wait_for_streams(capfire, 2)
            task_id = await create_elsewhere(mcp, "After the restart.")
            await wait_for_logs(capfire, "task completed {task_id}", 1)
    [lost] = [
        span
        for span in stream_spans(capfire, STREAM, pending=False)
        if (span.attributes or {}).get("rpc.response.status_code") == "-32000"
    ]
    assert error_records(capfire) == []
    assert (lost.attributes or {}).get("logfire.level_num") == WARN
    assert lost.status.status_code is StatusCode.UNSET
    assert exception_types(lost) == []
    assert logged_task_ids(capfire, "task completed {task_id}") == [task_id]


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
                _ = await collect(subscribe(client, "no.such.event"), 1)
    [span] = stream_spans(
        capfire, "MCP send events/stream no.such.event", pending=False
    )
    assert is_error(span)
    assert span.status.status_code is StatusCode.ERROR
    assert (span.attributes or {}).get("rpc.response.status_code") == "-32023"
