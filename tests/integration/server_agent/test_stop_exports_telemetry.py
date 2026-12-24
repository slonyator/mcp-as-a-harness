"""The event agent flushes its telemetry when it stops."""

import asyncio
import signal

import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire

from mcp_harness import telemetry
from mcp_harness.contract import WORK_AVAILABLE, Session
from tests.spans import error_records
from tests.support.ports import free_port
from tests.support.service_process import (
    READY_SECONDS,
    exported_before_flush,
    service_process,
    stopped,
    wait_for_line,
)
from tests.support.tasks import start_task


@pytest.mark.asyncio
@pytest.mark.filterwarnings(
    "ignore:Unclosed <MemoryObjectReceiveStream:ResourceWarning"
)
async def test_event_agent_cancels_a_held_model_and_flushes_clean_spans(
    capfire: CaptureLogfire,
) -> None:
    port = free_port()
    url = f"http://127.0.0.1:{port}/mcp"
    async with (
        service_process("mcp", port) as server,
        service_process("agent", 0, mcp_url=url) as agent,
        Session(
            lambda: Session.http(url, EventsClientExtension()), attempts=1
        ) as session,
        Session.http(url) as client,
    ):
        with telemetry.ExpectedOutcomes(
            (
                telemetry.Outcome(
                    name=f"MCP send events/stream {WORK_AVAILABLE}", code="-32000"
                ),
            )
        ):
            feed = await session.follow(WORK_AVAILABLE)
            received = asyncio.create_task(anext(feed.__aiter__()))
            await feed.wait_active()
        task = await start_task(client, "Hold until SIGTERM.")
        occurrence = await asyncio.wait_for(received, READY_SECONDS)
        assert occurrence.event_id == task.task_id
        await wait_for_line(agent, "MODEL HELD")
        status = await task.status()
        agent.send_signal(signal.SIGTERM)
        lines = await stopped(agent)
        final_status = await task.status()
        server.send_signal(signal.SIGTERM)
        server_lines = await stopped(server)
    assert error_records(capfire) == []
    assert agent.returncode == 0
    assert any(
        "EXPORTED agent run {task_id} | INTERNAL | False" in line for line in lines
    )
    assert any(
        "EXPORTED event agent task {task_id} | INTERNAL | False" in line
        for line in lines
    )
    assert not any(
        marker in line
        for line in lines
        for marker in ("task failed", "report_failure", "submit_result")
    )
    assert exported_before_flush(lines)
    assert status.status == "working"
    assert final_status.status == "working"
    server_records = exported_before_flush(server_lines)
    assert any("EXPORTED events/stream | SERVER" in line for line in server_records)
