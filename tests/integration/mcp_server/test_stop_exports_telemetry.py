"""The MCP server flushes its telemetry when it stops."""

import asyncio
import signal
import time

import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from mcp.types import INVALID_PARAMS

from mcp_harness import telemetry
from mcp_harness.contract import (
    WORK_AVAILABLE,
    WORK_COMPLETED,
    WORK_FAILED,
    Session,
    UnavailableError,
)
from mcp_harness.contract.connection import MCP_ERROR
from tests.conftest import tolerate_unclosed_push_stream
from tests.spans import error_records
from tests.support.ports import free_port
from tests.support.service_process import (
    EXPORT,
    READY_SECONDS,
    exported_before_flush,
    service_process,
    stopped,
)
from tests.support.sessions import drain
from tests.support.tasks import STREAM_ENDED, known_by_id, start_task

UNKNOWN_TASK = telemetry.Outcome(method="tasks/get", code="-32602")
_GRACE_SECONDS = 2.0
"""How long FastMCP lets Uvicorn wait for open requests before it cancels them."""


@pytest.mark.asyncio
@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
async def test_mcp_server_ends_open_event_streams_within_its_grace_and_flushes(
    capfire: CaptureLogfire, signum: signal.Signals
) -> None:
    port = free_port()
    url = f"http://127.0.0.1:{port}/mcp"
    with tolerate_unclosed_push_stream(), telemetry.ExpectedOutcomes((STREAM_ENDED,)):
        async with (
            service_process("mcp", port) as process,
            asyncio.timeout(READY_SECONDS),
            Session(
                lambda: Session.http(url, EventsClientExtension()), attempts=1
            ) as session,
            Session.http(url) as client,
        ):
            with (
                telemetry.ExpectedOutcomes((UNKNOWN_TASK,)),
                pytest.raises(MCP_ERROR) as unknown,
            ):
                _ = await known_by_id(client, "unknown-on-stop").status()
            feeds = [
                await session.follow(event_type)
                for event_type in (WORK_AVAILABLE, WORK_COMPLETED, WORK_FAILED)
            ]
            following = [asyncio.create_task(drain(aiter(feed))) for feed in feeds]
            for feed in feeds:
                await feed.wait_active()
            task = await start_task(client)
            status = await task.status()
            signalled = time.monotonic()
            process.send_signal(signum)
            lines = await stopped(process)
            elapsed = time.monotonic() - signalled
            losses = await asyncio.gather(*following, return_exceptions=True)
    exported = exported_before_flush(lines)
    records = [line.removeprefix(EXPORT).split(" | ") for line in exported]
    assert unknown.value.error.code == INVALID_PARAMS
    assert unknown.value.error.message == "Task unknown-on-stop not found"
    assert status.status == "working"
    assert [
        line
        for line in lines
        if line.startswith("ERROR")
        or "Exception in ASGI application" in line
        or "Traceback" in line
    ] == []
    assert elapsed < _GRACE_SECONDS
    assert process.returncode == -signum
    assert [type(loss) for loss in losses] == [UnavailableError] * 3
    assert [fields[1:3] for fields in records if fields[0] == "events/stream"] == [
        ["SERVER", "False"]
    ] * 3
    assert any(
        line.startswith("EXPORTED tasks/get | SERVER | False | 13 | ")
        and line.endswith(" | -32602")
        for line in exported
    )
    assert any(
        line.startswith("EXPORTED task created {task_id} | ")
        and f" | {task.task_id} | " in line
        for line in exported
    )
    assert records[-1][:4] == ["MCP server stopped", "INTERNAL", "False", "9"]
    assert error_records(capfire) == []
