"""DELETE cancels a Task, and a hand-back that comes too late changes nothing.

The MCP server is real: Streamable HTTP on a loopback port. The event agent is
held until a test releases it.
"""

import asyncio

import docket
import pytest
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue

from mcp_harness.client.gateway import Snapshot
from tests.spans import error_records, is_error, logs
from tests.support.client import INFO, WARN, logged_task_ids, wait_for_logs
from tests.support.following import (
    CANCELLED_LOG,
    SETTLE,
    Rig,
    post,
    post_created,
    quiet,
    rig,
)
from tests.support.server_agent import wait_for_completed

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]

RECEIVED = "event received {event_type} {task_id}"
REJECTED = "hand-back rejected {task_id}"
QUEUED = 11


def hand_back_spans(capfire: CaptureLogfire) -> list[ReadableSpan]:
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name
        in {"tools/call complete_task", "MCP send tools/call complete_task"}
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]


def levels(capfire: CaptureLogfire, template: str) -> list[AttributeValue | None]:
    return [
        (log.attributes or {}).get("logfire.level_num")
        for log in logs(capfire, template)
    ]


async def cancelled(r: Rig, task_id: str) -> None:
    response = await r.served.http.delete(f"/tasks/{task_id}")
    assert response.status_code == 204


async def test_a_cancelled_task_ends_cancelled_and_its_late_hand_back_is_rejected(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await post(r.served)
        await wait_for_logs(capfire, RECEIVED, 1)
        await cancelled(r, task_id)
        event = await stream.next_event()
        r.gate.set()
        await wait_for_logs(capfire, REJECTED, 1)
        read = await r.served.http.get(f"/tasks/{task_id}")
    assert event["event"] == "task.cancelled"
    assert Snapshot.model_validate_json(event["data"]) == Snapshot(
        task_id=task_id, status="cancelled"
    )
    assert read.status_code == 200
    assert Snapshot.model_validate_json(read.content).status == "cancelled"
    assert logged_task_ids(capfire, CANCELLED_LOG) == [task_id]
    assert levels(capfire, CANCELLED_LOG) == [INFO]
    assert levels(capfire, REJECTED) == [WARN]
    assert len(hand_back_spans(capfire)) >= 3
    assert not [span for span in hand_back_spans(capfire) if is_error(span)]
    assert error_records(capfire) == []


async def test_a_cancel_after_the_end_keeps_the_outcome(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await post(r.served)
        r.gate.set()
        completed = await stream.next_event()
        await cancelled(r, task_id)
        read = await r.served.http.get(f"/tasks/{task_id}")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(SETTLE):
                _ = await stream.next_event()
    assert completed["event"] == "task.completed"
    assert Snapshot.model_validate_json(read.content).status == "completed"
    assert logs(capfire, CANCELLED_LOG) == []
    assert error_records(capfire) == []


async def test_a_task_unknown_to_the_service_or_the_server_is_not_found(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r:
        never = await r.served.http.delete("/tasks/never")
        task_id = await post_created(r, capfire)
        async with r.polls.between():
            await r.mcp.stop()
            await r.mcp.start()
        forgotten = await r.served.http.delete(f"/tasks/{task_id}")
        r.gate.set()
    assert never.status_code == 404
    assert forgotten.status_code == 404
    assert error_records(capfire) == []


async def test_a_queued_task_is_cancelled_like_a_running_one(
    capfire: CaptureLogfire,
) -> None:
    async with rig() as r, r.served.events(graceful=True) as stream:
        ids = [await post(r.served) for _ in range(QUEUED)]
        await wait_for_logs(capfire, RECEIVED, 1)
        await cancelled(r, ids[-1])
        first = await stream.next_event()
        r.gate.set()
        rest = [await stream.next_event() for _ in range(QUEUED - 1)]
        await quiet()
        read = await r.served.http.get(f"/tasks/{ids[-1]}")
    assert (first["event"], first["id"]) == ("task.cancelled", ids[-1])
    assert sorted(event["id"] for event in rest) == sorted(ids[:-1])
    assert {event["event"] for event in rest} == {"task.completed"}
    assert Snapshot.model_validate_json(read.content).status == "cancelled"
    assert ids[-1] not in logged_task_ids(capfire, "task created {task_id}")
    assert ids[-1] not in logged_task_ids(capfire, RECEIVED)
    assert error_records(capfire) == []


def defer_docket_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[asyncio.Event, list[asyncio.Task[None]]]:
    """Acknowledge a cancel at once; Docket carries it out once the event is set."""
    opened = asyncio.Event()
    pending: list[asyncio.Task[None]] = []
    real = docket.Docket.cancel

    async def later(self: docket.Docket, key: str) -> None:
        _ = await opened.wait()
        await real(self, key)

    async def acknowledged(self: docket.Docket, key: str) -> None:
        pending.append(asyncio.create_task(later(self, key)))

    monkeypatch.setattr(docket.Docket, "cancel", acknowledged)
    return opened, pending


async def hand_back_arrives(
    capfire: CaptureLogfire, task_id: str, opened: asyncio.Event | None
) -> None:
    """Wait until the held hand-back was accepted, or rejected without a patch."""
    if opened is None:
        await wait_for_logs(capfire, REJECTED, 1)
        return
    await wait_for_completed(capfire, task_id)
    opened.set()


@pytest.mark.parametrize("accepted", [False, True])
async def test_a_hand_back_after_the_cancel_leaves_the_task_cancelled(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch, *, accepted: bool
) -> None:
    deferred = defer_docket_cancel(monkeypatch) if accepted else None
    opened = deferred[0] if deferred else None
    async with rig() as r, r.served.events(graceful=True) as stream:
        task_id = await post(r.served)
        await wait_for_logs(capfire, RECEIVED, 1)
        await cancelled(r, task_id)
        r.gate.set()
        await hand_back_arrives(capfire, task_id, opened)
        event = await stream.next_event()
        read = await r.served.http.get(f"/tasks/{task_id}")
        if deferred:
            for carried_out in deferred[1]:
                await carried_out
    assert event["event"] == "task.cancelled"
    assert Snapshot.model_validate_json(read.content).status == "cancelled"
    assert logged_task_ids(capfire, CANCELLED_LOG) == [task_id]
    assert bool(logs(capfire, REJECTED)) is not accepted
    assert error_records(capfire) == []
