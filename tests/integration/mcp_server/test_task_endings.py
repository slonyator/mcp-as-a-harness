"""The server tells a subscriber how a Task ended, after its end is saved."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack, aclosing, suppress
from functools import partial
from typing import Final, NamedTuple, final

import pytest
from docket import Docket, Execution, ExecutionState
from fastmcp import Client, FastMCP
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp_events import EventOccurrence, EventsClientExtension
from fastmcp_tasks.input_store import mark_cancelled
from fastmcp_tasks.keys import build_task_key
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind
from opentelemetry.util.types import AttributeValue
from pydantic import BaseModel

from mcp_harness import telemetry
from mcp_harness.contract import (
    PROCESS_TASK,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_CREATED,
    TASK_FAILED,
    Feed,
    Session,
    TaskCancelled,
    TaskCompleted,
    TaskFailed,
    UnavailableError,
)
from tests.conftest import (
    EVENT_TIMEOUT,
    listen,
    tolerate_unclosed_push_stream,
)
from tests.spans import descends_from, error_records, finished, logs
from tests.support.http_server import RestartableMcpServer
from tests.support.tasks import (
    RecordedEnding,
    cancel_task,
    hand_back,
    known_by_id,
    outcome_of,
    recording_server,
    settled,
    start_task,
)

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    ),
]
MARK_CANCELLED: Final = "fastmcp_tasks.handlers.mark_cancelled"
TERMINAL: Final = frozenset(
    {ExecutionState.COMPLETED, ExecutionState.FAILED, ExecutionState.CANCELLED}
)
ENDED_LOG: Final = "task ended {task_id}"
PAYLOADS: Final = {
    TASK_COMPLETED: TaskCompleted,
    TASK_FAILED: TaskFailed,
    TASK_CANCELLED: TaskCancelled,
}
STREAM_ENDED: Final = telemetry.Outcome(
    method="events/stream", message="SSE stream ended without a response"
)
type HttpClient = Client[StreamableHttpTransport]


class Receipt(BaseModel):
    event_type: str
    task_id: str
    status: str
    structured: bool


@final
class Receipts:
    """Every ending a listener received, each read once at once with tasks/get."""

    def __init__(self, client: HttpClient) -> None:
        self.client = client
        self.heard: list[tuple[str, str]] = []
        self.received: list[Receipt] = []
        self.readers: list[asyncio.Task[None]] = []
        self.arrived = asyncio.Condition()

    async def open(self, listenings: list[Session[StreamableHttpTransport]]) -> None:
        for event_type, listening in zip(PAYLOADS, listenings, strict=True):
            feed = await listening.follow(event_type)
            self.readers.append(asyncio.create_task(self.read(event_type, feed)))
            await feed.wait_active()

    async def read(self, event_type: str, feed: Feed[StreamableHttpTransport]) -> None:
        with suppress(UnavailableError):
            async for occurrence in feed:
                await self.receive(event_type, occurrence)

    async def receive(self, event_type: str, occurrence: EventOccurrence) -> None:
        task_id = PAYLOADS[event_type].parse(occurrence).task_id
        async with self.arrived:
            self.heard.append((event_type, task_id))
            self.arrived.notify_all()

    async def wait_for(self, task_ids: list[str]) -> None:
        async with self.arrived:
            await settled(
                self.arrived.wait_for(
                    lambda: all(
                        any(heard == task_id for _, heard in self.heard)
                        for task_id in task_ids
                    )
                )
            )
        await self.read_each()

    async def read_each(self) -> None:
        while len(self.received) < len(self.heard):
            event_type, task_id = self.heard[len(self.received)]
            got = await known_by_id(self.client, task_id).status()
            result = outcome_of(got) if got.status == "completed" else None
            self.received.append(
                Receipt(
                    event_type=event_type,
                    task_id=task_id,
                    status=got.status,
                    structured=(
                        result is not None and result.structured_content is not None
                    ),
                )
            )

    def of(self, task_id: str) -> list[Receipt]:
        return [r for r in self.received if r.task_id == task_id]

    async def end_with_the_server(self) -> None:
        async with asyncio.timeout(EVENT_TIMEOUT):
            await settled(asyncio.wait(self.readers))
        self.readers.clear()


def ending_logs(capfire: CaptureLogfire, task_id: str) -> list[ReadableSpan]:
    return [s for s in logs(capfire, ENDED_LOG) if attribute(s, "task_id") == task_id]


def attribute(span: ReadableSpan, key: str) -> AttributeValue | None:
    return None if span.attributes is None else span.attributes.get(key)


def creating_call(capfire: CaptureLogfire, task_id: str) -> ReadableSpan:
    [created] = [
        s
        for s in logs(capfire, "task created {task_id}")
        if attribute(s, "task_id") == task_id
    ]
    [call] = [
        s
        for s in finished(capfire, "tools/call")
        if s.kind is SpanKind.SERVER and descends_from(capfire, created, s)
    ]
    return call


async def terminal_state(execution: Execution) -> ExecutionState:
    async with (
        asyncio.timeout(EVENT_TIMEOUT),
        aclosing(execution.subscribe()) as events,
    ):
        async for event in events:
            if event["type"] == "state" and event["state"] in TERMINAL:
                return event["state"]
    msg = "the execution never reached a terminal state"
    raise AssertionError(msg)


async def connected(client: HttpClient) -> HttpClient:
    return client


class Scene(NamedTuple):
    client: HttpClient
    listener: HttpClient
    receipts: Receipts


async def observed(
    server: FastMCP[None], act: Callable[[Scene], Awaitable[None]]
) -> Receipts:
    mcp = RestartableMcpServer()
    await mcp.start(server.http_app(path="/mcp"))
    try:
        async with AsyncExitStack() as stack:
            listenings = [
                await stack.enter_async_context(
                    Session(
                        partial(Session.http, mcp.url, EventsClientExtension()),
                        attempts=1,
                    )
                )
                for _ in range(len(PAYLOADS) + 1)
            ]
            listener = await listenings[0].call(connected)
            async with Session.http(mcp.url) as client:
                receipts = Receipts(client)
                await receipts.open(listenings[1:])
                await act(Scene(client, listener, receipts))
            await mcp.stop()
            await receipts.end_with_the_server()
    finally:
        await mcp.stop()
    return receipts


async def test_a_subscriber_over_http_is_told_after_the_end_is_saved(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorder, server = recording_server(monkeypatch)
    started: list[str] = []

    async def hand_back_two(scene: Scene) -> None:
        created = await listen(scene.listener, TASK_CREATED, count=2)
        task = await start_task(scene.client)
        sentinel = await start_task(scene.client)
        started.extend([task.task_id, sentinel.task_id])
        await settled(created)
        _ = await hand_back(scene.client, task.task_id)
        _ = await hand_back(scene.client, sentinel.task_id)
        await scene.receipts.wait_for(started)

    with telemetry.ExpectedOutcomes((STREAM_ENDED,)), tolerate_unclosed_push_stream():
        receipts = await observed(server, hand_back_two)

    for task_id in started:
        [log] = ending_logs(capfire, task_id)
        assert [
            (r.event_type, r.status, r.structured) for r in receipts.of(task_id)
        ] == [(TASK_COMPLETED, "completed", True)]
        assert [(r.event_type, r.status) for r in recorder.records[task_id]] == [
            (TASK_COMPLETED, "completed")
        ]
        assert attribute(log, "outcome") == "completed"
        assert descends_from(capfire, log, creating_call(capfire, task_id))
    assert error_records(capfire) == []


async def test_a_cancel_saved_before_a_hand_back_commits_is_announced_as_cancelled(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorder, server = recording_server(monkeypatch)
    docket_states: list[ExecutionState] = []
    accepted: list[bool] = []
    started: list[str] = []
    reads: list[str] = []
    original = mark_cancelled

    async def cancel_while_handing_back(scene: Scene) -> None:
        async def hand_back_after_the_marker(
            docket: Docket, task_scope: str | None, task_id: str, ttl_seconds: int
        ) -> None:
            await original(docket, task_scope, task_id, ttl_seconds)
            result = await hand_back(scene.client, task_id)
            accepted.append(not result.is_error)
            [tool] = [t for t in [await server.get_tool(PROCESS_TASK)] if t is not None]
            key = build_task_key(task_scope, task_id, "tool", tool.key)
            [execution] = [
                e for e in [await docket.get_execution(key)] if e is not None
            ]
            docket_states.append(await terminal_state(execution))

        created = await listen(scene.listener, TASK_CREATED)
        task = await start_task(scene.client)
        started.append(task.task_id)
        await settled(created)
        monkeypatch.setattr(MARK_CANCELLED, hand_back_after_the_marker)
        await cancel_task(scene.client, task.task_id)
        monkeypatch.setattr(MARK_CANCELLED, original)
        reads.append((await known_by_id(scene.client, task.task_id).status()).status)
        await scene.receipts.wait_for(started)
        await recorder.wait_for(started)

    with telemetry.ExpectedOutcomes((STREAM_ENDED,)), tolerate_unclosed_push_stream():
        receipts = await observed(server, cancel_while_handing_back)

    [task_id] = started
    [log] = ending_logs(capfire, task_id)
    assert accepted == [True]
    assert docket_states == [ExecutionState.COMPLETED]
    assert reads == ["cancelled"]
    assert recorder.records[task_id] == [
        RecordedEnding(
            event_type=TASK_CANCELLED,
            data={"task_id": task_id},
            event_id=f"{task_id}:ended",
            status="cancelled",
            is_error=None,
        )
    ]
    assert [(r.event_type, r.status) for r in receipts.of(task_id)] == [
        (TASK_CANCELLED, "cancelled")
    ]
    assert attribute(log, "outcome") == "cancelled"
    assert error_records(capfire) == []
