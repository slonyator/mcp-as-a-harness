"""The MCP server flushes its telemetry when it stops."""

import asyncio
import signal

import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from mcp.types import INVALID_PARAMS

from mcp_harness import telemetry
from mcp_harness.contract import TASK_CREATED, Session
from mcp_harness.contract.connection import MCP_ERROR
from tests.spans import error_records
from tests.support.ports import free_port
from tests.support.service_process import (
    EXPORT,
    READY_SECONDS,
    exported_before_flush,
    service_process,
    stopped,
)
from tests.support.tasks import known_by_id, start_task


@pytest.mark.asyncio
@pytest.mark.filterwarnings(
    "ignore:Unclosed <MemoryObjectReceiveStream:ResourceWarning"
)
async def test_mcp_server_flushes_after_closing_an_open_event_stream(
    capfire: CaptureLogfire,
) -> None:
    port = free_port()
    url = f"http://127.0.0.1:{port}/mcp"
    async with (
        service_process("mcp", port) as process,
        asyncio.timeout(READY_SECONDS),
        Session(
            lambda: Session.http(url, EventsClientExtension()), attempts=1
        ) as session,
        Session.http(url) as client,
    ):
        with (
            telemetry.ExpectedOutcomes(
                (telemetry.Outcome(method="tasks/get", code="-32602"),)
            ),
            pytest.raises(MCP_ERROR) as unknown,
        ):
            _ = await known_by_id(client, "unknown-on-stop").status()
        feed = await session.follow(TASK_CREATED)
        events = feed.__aiter__()
        receiver = asyncio.create_task(anext(events))
        await feed.wait_active()
        task = await start_task(client)
        received = await asyncio.wait_for(receiver, READY_SECONDS)
        receiver = asyncio.create_task(anext(events))
        status = await task.status()
        process.send_signal(signal.SIGTERM)
        assert not receiver.done()
        _ = receiver.cancel()
        with pytest.raises(asyncio.CancelledError):
            await receiver
        lines = await stopped(process)
    assert error_records(capfire) == []
    assert unknown.value.error.code == INVALID_PARAMS
    assert unknown.value.error.message == "Task unknown-on-stop not found"
    assert received.event_id == task.task_id
    assert status.status == "working"
    assert process.returncode == -signal.SIGTERM
    records = exported_before_flush(lines)
    assert any(
        line.startswith("EXPORTED tasks/get | SERVER | False | 13 | ")
        and line.endswith(" | -32602")
        for line in records
    )
    assert any(
        line.startswith("EXPORTED task created {task_id} | ")
        and f" | {task.task_id} | " in line
        for line in records
    )
    assert any(
        line.startswith("EXPORTED events/stream | SERVER | False | ")
        for line in records
    )
    exported = [line.removeprefix(EXPORT).split(" | ") for line in records]
    assert [
        fields[1:4] for fields in exported if fields[0] == "MCP server stopped"
    ] == [["INTERNAL", "False", "9"]]
