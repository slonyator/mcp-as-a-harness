"""An ending event wakes a Task's wait; the Task's status decides the outcome.

The MCP server is real: Streamable HTTP on a loopback port. A held pause that
ends while its barrier is closed was ended by a wake, not by a poll.
"""

import asyncio

import pytest
from fastmcp.client.transports import StreamableHttpTransport
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan

from mcp_harness.client.gateway import Snapshot
from mcp_harness.contract import TASK_COMPLETED, Session, TaskCompleted
from tests.conftest import EVENT_TIMEOUT
from tests.integration.client.responses import WAIT_SPAN, frame_of
from tests.spans import descends_from, error_records, finished, logs
from tests.support.client import wait_for_logs
from tests.support.endings import Endings
from tests.support.following import (
    CANCELLED_LOG,
    FAILED_LOG,
    SETTLE,
    Rig,
    post,
    rig,
)
from tests.support.server_agent import wait_for_completed
from tests.support.streams import Relayed, relaying
from tests.support.tasks import hand_back_failure

pytestmark = [
    pytest.mark.asyncio,
]

FOLLOWED = "task endings followed {event_type}"
SUBSCRIBED = "subscribed to {event_type}"
WOKEN = "task woken {task_id}"
RESULT = "task result {task_id}"
SEND_GET = "MCP send tasks/get"
GET = "tasks/get"
ENDINGS = 3


async def ready(capfire: CaptureLogfire) -> None:
    await wait_for_logs(capfire, FOLLOWED, ENDINGS)
    await wait_for_logs(capfire, SUBSCRIBED, 1)


async def started_held(r: Rig, capfire: CaptureLogfire) -> str:
    """POST a Task with the barrier armed and return its id once paused."""
    await ready(capfire)
    r.polls.arm()
    task_id = await post(r.served)
    await r.polls.entered()
    return task_id


def wait_of(capfire: CaptureLogfire, task_id: str) -> ReadableSpan:
    [wait] = [
        span
        for span in logs(capfire, WAIT_SPAN)
        if (span.attributes or {}).get("task_id") == task_id
    ]
    return wait


def wakes_of(capfire: CaptureLogfire, task_id: str) -> list[str]:
    return [
        str((span.attributes or {}).get("event_type"))
        for span in logs(capfire, WOKEN)
        if (span.attributes or {}).get("task_id") == task_id
    ]


def reads_of(capfire: CaptureLogfire, wait: ReadableSpan) -> list[ReadableSpan]:
    return [
        span
        for span in finished(capfire, SEND_GET)
        if descends_from(capfire, span, wait)
    ]


async def test_a_completed_task_wakes_its_wait(capfire: CaptureLogfire) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await started_held(r, capfire)
        r.gate.set()
        event = await stream.next_event()
        r.polls.release()
        await wait_for_completed(capfire, task_id)
    wait = wait_of(capfire, task_id)
    assert event["event"] == "task.completed"
    assert frame_of(event).status == "completed"
    assert wakes_of(capfire, task_id) == ["task.completed"]
    assert len(reads_of(capfire, wait)) == 2
    assert [
        (span.attributes or {}).get("task_id") for span in logs(capfire, RESULT)
    ] == [task_id]
    assert error_records(capfire) == []


async def test_a_failed_task_wakes_its_wait(capfire: CaptureLogfire) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await started_held(r, capfire)
        async with Session.http(r.mcp.url) as worker:
            await wait_for_logs(capfire, "task claimed {task_id}", 1)
            [claimed] = logs(capfire, "task claimed {task_id}")
            handed = await hand_back_failure(
                worker,
                task_id,
                "boom",
                claimant=str((claimed.attributes or {})["claimant"]),
            )
        event = await stream.next_event()
        r.polls.release()
    assert not handed.is_error
    assert event["event"] == "task.failed"
    assert frame_of(event).status == "failed"
    assert frame_of(event).error == "boom"
    assert wakes_of(capfire, task_id) == ["task.failed"]
    assert len(logs(capfire, FAILED_LOG)) == 1
    assert error_records(capfire) == []


async def test_a_cancelled_task_wakes_its_wait(capfire: CaptureLogfire) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await started_held(r, capfire)
        response = await r.served.http.delete(f"/tasks/{task_id}")
        event = await stream.next_event()
        r.polls.release()
    assert response.status_code == 204
    assert frame_of(event) == Snapshot(task_id=task_id, status="cancelled")
    assert wakes_of(capfire, task_id) == ["task.cancelled"]
    assert len(logs(capfire, CANCELLED_LOG)) == 1
    assert error_records(capfire) == []


async def test_the_status_decides_when_the_event_says_otherwise(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    endings = Endings()
    endings.patch(monkeypatch)
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await started_held(r, capfire)
        endings.relabel(task_id, TaskCompleted)
        _ = await r.served.http.delete(f"/tasks/{task_id}")
        event = await stream.next_event()
        r.polls.release()
    assert frame_of(event) == Snapshot(task_id=task_id, status="cancelled")
    assert wakes_of(capfire, task_id) == ["task.completed"]
    assert len(logs(capfire, CANCELLED_LOG)) == 1
    assert logs(capfire, RESULT) == []
    assert error_records(capfire) == []


async def test_a_lost_signal_is_reconciled_by_polling(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    endings = Endings()
    endings.patch(monkeypatch)
    async with rig() as r, r.served.events(graceful=True) as stream:
        await ready(capfire)
        r.polls.arm()
        task_id = await post(r.served)
        endings.drop(task_id)
        await r.polls.entered()
        r.gate.set()
        await endings.dropped_ending(task_id)
        r.polls.release()
        event = await stream.next_event()
    assert event["event"] == "task.completed"
    assert wakes_of(capfire, task_id) == []
    assert error_records(capfire) == []


async def test_an_early_signal_leaves_the_task_followed(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    endings = Endings()
    endings.patch(monkeypatch)
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await started_held(r, capfire)
        _ = await endings.forge(task_id, TaskCompleted)
        await r.polls.entered(2)
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(SETTLE):
                _ = await stream.next_event()
        early_outcomes = logs(capfire, RESULT)
        r.gate.set()
        event = await stream.next_event()
        r.polls.release()
    wait = wait_of(capfire, task_id)
    assert early_outcomes == []
    assert event["event"] == "task.completed"
    assert wakes_of(capfire, task_id) == ["task.completed", "task.completed"]
    assert len(reads_of(capfire, wait)) == 3
    assert len(logs(capfire, RESULT)) == 1
    assert error_records(capfire) == []


async def test_a_repeated_signal_gives_one_frame_per_stream(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    relays: list[Relayed[StreamableHttpTransport]] = relaying(
        monkeypatch, TASK_COMPLETED
    )
    async with (
        rig(request_timeout=EVENT_TIMEOUT) as r,
        r.served.events(graceful=True) as first,
        r.served.events(graceful=True) as second,
    ):
        await ready(capfire)
        r.polls.arm()
        task_id = await post(r.served)
        await r.polls.entered()
        relays[0].repeat(f"{task_id}:ended")
        r.held.hold(GET, 1)
        r.polls.release()
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await r.held.held.wait()
        r.gate.set()
        await relays[0].delivered(f"{task_id}:ended", times=2)
        r.held.release()
        frames = [await first.next_event(), await second.next_event()]
    rests = [await first.rest(), await second.rest()]
    assert [frame["event"] for frame in frames] == ["task.completed"] * 2
    assert [frame["id"] for frame in frames] == [task_id] * 2
    assert rests == ["", ""]
    assert wakes_of(capfire, task_id) == []
    assert [
        (span.attributes or {}).get("task_id") for span in logs(capfire, RESULT)
    ] == [task_id]
    assert error_records(capfire) == []
