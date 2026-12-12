"""The client agent follows a Task through slow, lost and silent MCP servers.

The MCP server is real: Streamable HTTP on a loopback port. The event agent is
held until a test releases it, so every Task stays working while the server
misbehaves.
"""

import asyncio
from contextlib import AsyncExitStack
from typing import Final

import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.client.broadcast import UNREACHABLE
from mcp_harness.client.gateway import Snapshot
from tests.conftest import EVENT_TIMEOUT
from tests.spans import error_records, logs
from tests.support.client import (
    LOST,
    REOPENED,
    connection_logs,
    logged_task_ids,
    wait_for_logs,
)
from tests.support.following import (
    GET,
    LOST_LOG,
    SETTLE,
    post,
    quiet,
    rig,
)
from tests.support.server_agent import wait_for_completed
from tests.support.unreachable import silent_app

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]

LONG_TASK_POLLS: Final = 20


def frame_of(event: dict[str, str]) -> Snapshot:
    return Snapshot.model_validate_json(event["data"])


async def test_a_long_task_is_followed_quietly_until_a_poll_goes_unanswered(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await post(r.served)
        await r.polls.after(LONG_TASK_POLLS)
        before = (logs(capfire, LOST_LOG), connection_logs(capfire))
        r.held.hold(GET, 1)
        await wait_for_logs(capfire, LOST_LOG, 1)
        r.gate.set()
        event = await stream.next_event()
    assert before == ([], [])
    assert logged_task_ids(capfire, LOST_LOG) == [task_id]
    assert [name for name, _level, _attempt in connection_logs(capfire)] == [
        LOST,
        REOPENED,
    ]
    assert event["event"] == "task.completed"
    assert event["id"] == task_id
    assert error_records(capfire) == []


async def test_a_server_that_answers_no_poll_ends_the_task_unreachable_once(
    capfire: CaptureLogfire,
) -> None:
    async with rig(attempts=3) as r, r.served.events(graceful=True) as stream:
        r.held.hold(GET)
        task_id = await post(r.served)
        event = await stream.next_event()
        seen_at_the_frame = r.held.seen[GET]
        await quiet()
        r.gate.set()
    assert frame_of(event) == Snapshot(
        task_id=task_id, status="failed", error=UNREACHABLE
    )
    assert event["event"] == "task.failed"
    assert seen_at_the_frame == r.held.seen[GET] == 3
    assert logged_task_ids(capfire, LOST_LOG) == [task_id] * 3
    assert error_records(capfire) == []


async def test_a_successful_poll_resets_the_budget(capfire: CaptureLogfire) -> None:
    async with rig(attempts=3) as r, r.served.events(graceful=True) as stream:
        r.held.hold(GET, 2)
        task_id = await post(r.served)
        await r.polls.after(1)
        async with r.polls.between():
            r.held.hold(GET, 2)
        await wait_for_logs(capfire, LOST_LOG, 4)
        r.gate.set()
        event = await stream.next_event()
    assert frame_of(event).status == "completed"
    assert logged_task_ids(capfire, LOST_LOG) == [task_id] * 4
    assert error_records(capfire) == []


async def test_an_error_response_to_a_poll_is_a_lost_connection(
    capfire: CaptureLogfire,
) -> None:
    async with (
        rig(error_responses_on=GET, errors=1) as r,
        r.served.events(graceful=True) as stream,
    ):
        task_id = await post(r.served)
        await wait_for_logs(capfire, LOST_LOG, 1)
        r.gate.set()
        event = await stream.next_event()
    assert frame_of(event).status == "completed"
    assert logged_task_ids(capfire, LOST_LOG) == [task_id]
    assert [name for name, _level, _attempt in connection_logs(capfire)] == [
        LOST,
        REOPENED,
    ]
    assert {
        str((span.attributes or {}).get("rpc.response.status_code"))
        for span in error_records(capfire)
    } == {"-32603"}
    assert {span.name for span in error_records(capfire)} == {
        GET,
        "MCP send tasks/get",
    }


async def test_a_server_that_never_completes_a_handshake_ends_the_task_unreachable(
    capfire: CaptureLogfire,
) -> None:
    async with rig(attempts=2) as r, r.served.events(graceful=True) as stream:
        task_id = await post(r.served)
        async with r.polls.between():
            await r.mcp.stop()
            await r.mcp.start(silent_app())
        async with asyncio.timeout(EVENT_TIMEOUT):
            event = await stream.next_event()
        r.gate.set()
    assert frame_of(event) == Snapshot(
        task_id=task_id, status="failed", error=UNREACHABLE
    )
    assert logged_task_ids(capfire, LOST_LOG) == [task_id]
    assert len(logs(capfire, "connection attempt {attempt} of {attempts} failed")) == 2
    assert error_records(capfire) == []


async def test_a_stream_opened_before_the_wait_saw_the_end_gets_the_frame(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r, AsyncExitStack() as streams:
        task_id = await post(r.served)
        async with r.polls.between():
            r.gate.set()
            await wait_for_completed(capfire, task_id)
            early = await streams.enter_async_context(r.served.events())
        event = await early.next_event()
        late = await streams.enter_async_context(r.served.events(graceful=True))
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(SETTLE):
                _ = await late.next_event()
    assert event["event"] == "task.completed"
    assert event["id"] == task_id
