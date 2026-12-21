"""The client agent follows a Task through slow, lost and silent MCP servers.

It also ends a Task failed when the server answers a poll with an error of
its own.

The MCP server is real: Streamable HTTP on a loopback port. The event agent is
held until a test releases it, so every Task stays working while the server
misbehaves.
"""

import asyncio
import functools
from contextlib import AsyncExitStack
from typing import Final

import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.trace import StatusCode

from mcp_harness.client.api import App
from mcp_harness.client.gateway import UNREACHABLE, Snapshot
from mcp_harness.contract import Session
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT
from tests.integration.client.responses import WAIT_SPAN, frame_of
from tests.spans import error_records, exception_types, logs
from tests.support.asgi import serving
from tests.support.client import (
    ENDINGS,
    LOST,
    REOPENED,
    WARN,
    FastPolls,
    ScriptedReview,
    connection_logs,
    http_health,
    logged_task_ids,
    reopened_streams,
    stream_opens,
    wait_for_logs,
)
from tests.support.endings import Endings
from tests.support.following import (
    FAILED_LOG,
    GET,
    LOST_LOG,
    SETTLE,
    post,
    post_created,
    quiet,
    rig,
    serving_server,
)
from tests.support.server_agent import wait_for_completed
from tests.support.tasks import RejectTaskReads
from tests.support.unreachable import silent_app

pytestmark = [
    pytest.mark.asyncio,
]

LONG_TASK_POLLS: Final = 20
WOKEN_LOG: Final = "task woken {task_id}"
_GIVEN_UP_LOG: Final = "task given up {task_id}"
FOLLOWED_LOG: Final = "task endings followed {event_type}"
SHORT_RESULT_TIMEOUT: Final = 0.5
CLIENT_ATTEMPTS: Final = 2


async def test_a_long_task_is_followed_quietly_until_a_poll_goes_unanswered(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        await wait_for_logs(capfire, FOLLOWED_LOG, ENDINGS)
        opened = stream_opens(capfire)
        task_id = await post(r.served)
        await r.polls.after(LONG_TASK_POLLS)
        before = (logs(capfire, LOST_LOG), connection_logs(capfire))
        r.held.hold(GET, 1)
        await wait_for_logs(capfire, LOST_LOG, 1)
        r.gate.set()
        event = await stream.next_event()
        await reopened_streams(capfire, opened)
        r.gate.clear()
        r.polls.arm()
        second = await post(r.served)
        await r.polls.entered()
        r.gate.set()
        woken_event = await stream.next_event()
        r.polls.release()
    assert before == ([], [])
    [lost] = logs(capfire, LOST_LOG)
    [wait] = [
        span
        for span in logs(capfire, WAIT_SPAN)
        if (span.attributes or {}).get("task_id") == task_id
    ]
    assert woken_event["id"] == second
    assert logged_task_ids(capfire, WOKEN_LOG).count(second) == 1
    wait_context = wait.get_span_context()
    assert wait_context is not None
    assert logged_task_ids(capfire, LOST_LOG) == [task_id]
    assert (lost.attributes or {}).get("logfire.level_num") == WARN
    assert lost.parent is not None
    assert lost.parent.span_id == wait_context.span_id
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
    [wait] = logs(capfire, WAIT_SPAN)
    [given_up] = logs(capfire, _GIVEN_UP_LOG)
    assert (given_up.attributes or {}).get("task_id") == task_id
    assert (given_up.attributes or {}).get("reason") == UNREACHABLE
    assert (given_up.attributes or {}).get("logfire.level_num") == WARN
    assert frame_of(event) == Snapshot(
        task_id=task_id, status="failed", error=UNREACHABLE
    )
    assert event["event"] == "task.failed"
    assert seen_at_the_frame == r.held.seen[GET] == 3
    assert logged_task_ids(capfire, LOST_LOG) == [task_id] * 3
    assert logged_task_ids(capfire, FAILED_LOG) == [task_id]
    assert wait.status.status_code is StatusCode.UNSET
    assert exception_types(wait) == []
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
    async with rig() as r, r.served.events(graceful=True) as stream:
        r.errors.arm(GET, 1)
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
    async with (
        rig(attempts=CLIENT_ATTEMPTS) as r,
        r.served.events(graceful=True) as stream,
    ):
        task_id = await post_created(r, capfire)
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
    assert [
        (log.attributes or {}).get("attempt")
        for log in logs(capfire, "connection attempt {attempt} of {attempts} failed")
        if (log.attributes or {}).get("attempts") == CLIENT_ATTEMPTS
    ] == [1, 2]
    assert error_records(capfire) == []


async def test_a_stream_opened_before_the_wait_saw_the_end_gets_the_frame(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    endings = Endings()
    endings.patch(monkeypatch)
    async with rig() as r, AsyncExitStack() as streams:
        task_id = await post(r.served)
        endings.drop(task_id)
        async with r.polls.between():
            r.gate.set()
            await wait_for_completed(capfire, task_id)
            await endings.dropped_ending(task_id)
            early = await streams.enter_async_context(r.served.events())
        event = await early.next_event()
        late = await streams.enter_async_context(r.served.events(graceful=True))
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(SETTLE):
                _ = await late.next_event()
        after = await post(r.served)
        later = await late.next_event()
    assert event["event"] == "task.completed"
    assert event["id"] == task_id
    assert later["event"] == "task.completed"
    assert later["id"] == after


async def test_a_servers_own_poll_error_ends_the_task_failed_with_one_frame(
    capfire: CaptureLogfire,
) -> None:
    server = Instance.create(result_timeout_seconds=SHORT_RESULT_TIMEOUT)
    rejecting = RejectTaskReads()
    rejecting.armed = True
    server.add_middleware(rejecting)
    polls = FastPolls()
    async with serving_server(server.http_app(path="/mcp")) as mcp:
        client = App(
            functools.partial(Session.http, mcp.url, EventsClientExtension()),
            http_health(mcp.url),
            ScriptedReview().model,
            attempts=1,
            sleep=polls,
        ).build()
        async with serving(client) as served, served.events(graceful=True) as stream:
            task_id = await post(served)
            event = await stream.next_event()
            polled_at_the_end = len(polls.seconds)
            await quiet()
            rejecting.armed = False
            fetched = await served.http.get(f"/tasks/{task_id}")

    frame = Snapshot.model_validate_json(event["data"])
    assert frame == Snapshot(
        task_id=task_id, status="failed", error="bad params for test"
    )
    assert Snapshot.model_validate_json(fetched.content) == frame
    assert logged_task_ids(capfire, FAILED_LOG) == [task_id]
    assert [
        (log.attributes or {}).get("logfire.level_num")
        for log in logs(capfire, FAILED_LOG)
    ] == [WARN]
    assert len(polls.seconds) == polled_at_the_end
    [span] = logs(capfire, WAIT_SPAN)
    assert span.status.status_code is StatusCode.ERROR
    assert exception_types(span) == ["mcp_harness.client.gateway.ServerError"]
