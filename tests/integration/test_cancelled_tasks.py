"""A cancelled Task through the client, the MCP server and the event agent.

The MCP server is real: Streamable HTTP on a loopback port. The event agent
reads the cancellation the way it does in production, or only when a test
releases it.
"""

import asyncio

import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import EventSubscription
from logfire.testing import CaptureLogfire

from mcp_harness.client.gateway import Snapshot
from mcp_harness.contract import TASK_CANCELLED, Subscription
from tests.conftest import EVENT_TIMEOUT
from tests.spans import error_records, finished, is_error, logs
from tests.support.client import INFO, WARN, logged_task_ids, wait_for_logs
from tests.support.following import CANCELLED_LOG, Rig, post, rig
from tests.support.server_agent import HeldModel, WorkerConnections
from tests.support.streams import OPEN_SUBSCRIPTION, Relayed

pytestmark = [
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
    pytest.mark.asyncio,
]

REJECTED = "hand-back rejected {task_id}"
RECEIVED = "event received {event_type} {task_id}"
SUBSCRIBED = "subscribed to {event_type}"
STOPPED = "task stopped {task_id}"


async def cancelled(r: Rig, task_id: str) -> None:
    response = await r.served.http.delete(f"/tasks/{task_id}")
    assert response.status_code == 204
    assert response.content == b""


def hand_back_spans(capfire: CaptureLogfire, tool: str) -> list[str]:
    return [
        span.name
        for span in finished(capfire, "")
        if span.name in {f"tools/call {tool}", f"MCP send tools/call {tool}"}
    ]


async def test_a_cancelled_task_ends_cancelled_and_the_event_agent_stops(
    capfire: CaptureLogfire,
) -> None:
    model = HeldModel()
    async with (
        rig(worker=model.worker()) as r,
        r.served.events(graceful=True) as stream,
    ):
        await wait_for_logs(capfire, SUBSCRIBED, 2)
        try:
            task_id = await post(r.served)
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await model.entered.wait()
            await cancelled(r, task_id)
            await wait_for_logs(capfire, STOPPED, 1)
            event = await stream.next_event()
            read = await r.served.http.get(f"/tasks/{task_id}")
        finally:
            model.release.set()
    assert await stream.rest() == ""
    assert event["event"] == "task.cancelled"
    assert Snapshot.model_validate_json(event["data"]) == Snapshot(
        task_id=task_id, status="cancelled"
    )
    assert Snapshot.model_validate_json(read.content).status == "cancelled"
    assert logged_task_ids(capfire, CANCELLED_LOG) == [task_id]
    [stopped] = logs(capfire, STOPPED)
    assert (stopped.attributes or {}).get("task_id") == task_id
    assert (stopped.attributes or {}).get("stage") == "running"
    assert hand_back_spans(capfire, "complete_task") == []
    assert hand_back_spans(capfire, "fail_task") == []
    assert logs(capfire, "hand-back rejected {task_id}") == []
    assert error_records(capfire) == []


async def test_a_cancelled_task_ends_cancelled_and_its_late_hand_back_is_rejected(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    connections = WorkerConnections()
    relays: asyncio.Queue[Relayed[StreamableHttpTransport]] = asyncio.Queue()

    def hold_the_worker(
        client: Client[StreamableHttpTransport],
        event_type: str,
        *,
        cursor: str | None,
    ) -> EventSubscription | Relayed[StreamableHttpTransport]:
        if event_type != TASK_CANCELLED or client not in connections.clients:
            return OPEN_SUBSCRIPTION(client, event_type, cursor=cursor)
        relay = Relayed(client, event_type, cursor=cursor)
        relay.release.clear()
        relays.put_nowait(relay)
        return relay

    monkeypatch.setattr(Subscription, "open", hold_the_worker)
    async with (
        rig(worker_connect=connections) as r,
        r.served.events(graceful=True) as stream,
    ):
        await wait_for_logs(capfire, SUBSCRIBED, 2)
        relay = await asyncio.wait_for(relays.get(), EVENT_TIMEOUT)
        try:
            task_id = await post(r.served)
            await wait_for_logs(capfire, RECEIVED, 1)
            await cancelled(r, task_id)
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await relay.holding.wait()
            event = await stream.next_event()
            r.gate.set()
            await wait_for_logs(capfire, REJECTED, 1)
            read = await r.served.http.get(f"/tasks/{task_id}")
            relay.release.set()
            await relay.delivered(f"{task_id}:ended")
        finally:
            relay.release.set()
            r.gate.set()
    assert await stream.rest() == ""
    assert logged_task_ids(capfire, CANCELLED_LOG) == [task_id]
    assert read.status_code == 200
    assert Snapshot.model_validate_json(read.content).status == "cancelled"
    assert event["event"] == "task.cancelled"
    assert Snapshot.model_validate_json(event["data"]) == Snapshot(
        task_id=task_id, status="cancelled"
    )
    assert [
        (log.attributes or {}).get("logfire.level_num")
        for log in logs(capfire, CANCELLED_LOG)
    ] == [INFO]
    assert [
        (log.attributes or {}).get("logfire.level_num")
        for log in logs(capfire, REJECTED)
    ] == [WARN]
    assert len(hand_back_spans(capfire, "complete_task")) >= 3
    assert not [
        span
        for span in finished(capfire, "")
        if span.name
        in {"tools/call complete_task", "MCP send tools/call complete_task"}
        and is_error(span)
    ]
    assert logs(capfire, STOPPED) == []
    assert error_records(capfire) == []
