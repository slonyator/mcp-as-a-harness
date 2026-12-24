import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final, Literal, final, override

import logfire
import pytest
from fastmcp import FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INVALID_PARAMS
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode
from opentelemetry.util.types import AttributeValue

from mcp_harness.client.agent import Agent
from mcp_harness.client.broadcast import Subscribers
from mcp_harness.client.coordination import Coordinator, StoppedError
from mcp_harness.client.gateway import UNREACHABLE, Snapshot, TaskServer
from mcp_harness.contract import WORK_COMPLETED, Session, Subscription
from mcp_harness.mcp_server import Instance
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    connect,
    tolerate_unclosed_push_stream,
)
from tests.spans import descends_from, error_records, exception_types, logs
from tests.support.client import (
    INFO,
    WARN,
    FastPolls,
    ScriptedStart,
    logged_task_ids,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer, serve_holding
from tests.support.sessions import STALL_TIMEOUT, session_on
from tests.support.streams import Relayed, Tracked, relaying
from tests.support.tasks import (
    RESULT,
    TEXT,
    RejectTaskReads,
    cancel_task,
    ending_tasks,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
    start_task,
    wait_created,
)
from tests.support.unreachable import Unanswered

RESULT_LOG: Final = "task result {task_id}"
CANCELLED_LOG: Final = "task cancelled {task_id}"
FOLLOWED: Final = "task endings followed {event_type}"
WOKEN_LOG: Final = "task woken {task_id}"
WAIT_SPAN: Final = "task wait {task_id}"
FAILED_LOG: Final = "task result failed {task_id}"
STOPPED_LOG: Final = "task wait stopped {task_id}"
SETTLE_STEPS: Final = 20


async def settle() -> None:
    for _ in range(SETTLE_STEPS):
        await asyncio.sleep(0)


@final
class HoldFirstTaskRead(Middleware):
    def __init__(self) -> None:
        self.held = asyncio.Event()
        self.release = asyncio.Event()
        self._first = True

    @override
    async def on_message[MessageT, ResultT](
        self,
        context: MiddlewareContext[MessageT],
        call_next: CallNext[MessageT, ResultT],
    ) -> ResultT:
        if context.method == "tasks/get" and self._first:
            self._first = False
            self.held.set()
            _ = await self.release.wait()
            raise MCPError(INVALID_PARAMS, "bad params for test")
        return await call_next(context)


@dataclass(frozen=True, slots=True)
class Following:
    """A coordinator running on a session to `mcp`, its subscribers and a client."""

    mcp: FastMCP[None]
    server: TaskServer
    client: InMemoryClient
    coordinator: Coordinator
    subscribers: Subscribers


@dataclass(frozen=True, slots=True)
class Started:
    """A started, still waiting original with the stream its outcome goes to."""

    following: Following
    stream: AsyncGenerator[Snapshot]
    task_id: str

    @property
    def mcp(self) -> FastMCP[None]:
        return self.following.mcp

    @property
    def client(self) -> InMemoryClient:
        return self.following.client

    @property
    def coordinator(self) -> Coordinator:
        return self.following.coordinator

    @property
    def server(self) -> TaskServer:
        return self.following.server


@asynccontextmanager
async def following(
    mcp: FastMCP[None],
    polls: FastPolls | None = None,
    scripted: ScriptedStart | None = None,
) -> AsyncGenerator[Following]:
    with tolerate_unclosed_push_stream():
        async with (
            connect(mcp) as client,
            Session(lambda: connect(mcp), attempts=1) as session,
        ):
            server = TaskServer(session, sleep=polls or FastPolls())
            subscribers = Subscribers()
            agent = Agent((scripted or ScriptedStart()).model, server)
            coordinator = Coordinator(server, agent, subscribers)
            async with coordinator.running():
                yield Following(mcp, server, client, coordinator, subscribers)


@asynccontextmanager
async def tracked(scripted: ScriptedStart) -> AsyncGenerator[Started]:
    mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with ending_tasks(mcp), following(mcp, scripted=scripted) as running:
        stream = running.subscribers.open()
        task_id = await running.coordinator.start(TEXT)
        yield Started(running, stream, task_id)


async def next_snapshot(stream: AsyncGenerator[Snapshot]) -> Snapshot | None:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await anext(stream, None)


async def outcome(t: Started) -> Snapshot:
    received = await next_snapshot(t.stream)
    assert received is not None
    return received


async def polled(polls: FastPolls) -> None:
    async with asyncio.timeout(EVENT_TIMEOUT):
        _ = await polls.polled.wait()


def wait_spans(capfire: CaptureLogfire) -> list[ReadableSpan]:
    return logs(capfire, WAIT_SPAN)


def levels(capfire: CaptureLogfire, template: str) -> list[AttributeValue | None]:
    return [
        (log.attributes or {}).get("logfire.level_num")
        for log in logs(capfire, template)
    ]


def cancelled(task_id: str) -> Snapshot:
    return Snapshot(task_id=task_id, status="cancelled")


class TestRunning:
    @pytest.mark.asyncio
    async def test_ends_every_wait_without_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with ending_tasks(mcp):
            async with following(mcp, polls) as running:
                stream = running.subscribers.open()
                task_id = await running.coordinator.start(TEXT)
                await polled(polls)
            running.subscribers.close()
            received = await next_snapshot(stream)

        [span] = wait_spans(capfire)
        [stopped] = logs(capfire, STOPPED_LOG)
        assert received is None
        assert logged_task_ids(capfire, STOPPED_LOG) == [task_id]
        assert levels(capfire, STOPPED_LOG) == [WARN]
        assert descends_from(capfire, stopped, span)
        assert span.end_time is not None
        assert span.status.status_code is StatusCode.UNSET
        assert exception_types(span) == []
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_releases_every_ending_feed_and_ends_its_span_without_an_error(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        feeds: list[Tracked[FastMCPTransport]] = []

        def open_tracked(
            client: InMemoryClient, name: str, *, cursor: str | None
        ) -> Tracked[FastMCPTransport]:
            feeds.append(Tracked(client, name, cursor=cursor))
            return feeds[-1]

        monkeypatch.setattr(Subscription, "open", open_tracked)
        async with ending_tasks(mcp), following(mcp, polls) as running:
            await wait_for_logs(capfire, FOLLOWED, 3)
            _ = await running.coordinator.start(TEXT)
            await polled(polls)

        spans = logs(capfire, "task endings {event_type}")
        assert len(feeds) == 3
        assert all(feed.released for feed in feeds)
        assert len(spans) == 3
        assert all(span.end_time is not None for span in spans)
        assert all(span.status.status_code is StatusCode.UNSET for span in spans)
        assert [exception_types(span) for span in spans] == [[]] * 3
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_an_ending_of_a_task_started_elsewhere_wakes_nothing(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        relays: list[Relayed[FastMCPTransport]] = relaying(monkeypatch, WORK_COMPLETED)
        async with following(mcp, polls) as running, connect(mcp) as other:
            stream = running.subscribers.open()
            await wait_for_logs(capfire, FOLLOWED, 3)
            polls.arm()
            local = await running.coordinator.start(TEXT)
            await polls.entered()
            foreign = await start_task(other, TEXT)
            await hand_back_when_waiting(other, capfire, foreign.task_id)
            await relays[0].delivered(f"{foreign.task_id}:ended")
            await hand_back_when_waiting(running.client, capfire, local)
            received = await next_snapshot(stream)
            polls.release()

        assert received == Snapshot(task_id=local, status="completed", result=RESULT)
        assert logged_task_ids(capfire, WOKEN_LOG) == [local]
        assert [
            (e.name, dict(e.attributes or {})) for e in error_records(capfire)
        ] == []


class TestStart:
    @pytest.mark.asyncio
    async def test_a_wake_is_logged_in_the_wait_before_the_outcome(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as running:
            stream = running.subscribers.open()
            polls.arm()
            task_id = await running.coordinator.start(TEXT)
            await polls.entered()
            await hand_back_when_waiting(running.client, capfire, task_id)
            received = await next_snapshot(stream)
        polls.release()

        [span] = wait_spans(capfire)
        [woken] = logs(capfire, WOKEN_LOG)
        [result] = logs(capfire, RESULT_LOG)
        assert received == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert levels(capfire, WOKEN_LOG) == [INFO]
        assert woken.end_time is not None
        assert result.start_time is not None
        assert woken.end_time <= result.start_time
        assert woken.attributes is not None
        assert woken.attributes["event_type"] == "work.completed"
        assert woken.attributes["task_id"] == task_id
        assert descends_from(capfire, woken, span)
        assert descends_from(capfire, result, span)
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_follows_a_task_to_its_result(self, capfire: CaptureLogfire) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as running:
            stream = running.subscribers.open()
            with logfire.span("request"):
                link = trace.get_current_span().get_span_context()
                task_id = await running.coordinator.start(TEXT)
            await polled(polls)
            await hand_back_when_waiting(running.client, capfire, task_id)
            received = await next_snapshot(stream)
            read = await running.coordinator.read(task_id)

        [span] = wait_spans(capfire)
        assert received == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert read == received
        assert logged_task_ids(capfire, RESULT_LOG) == [task_id]
        assert levels(capfire, RESULT_LOG) == [INFO]
        assert span.parent is None
        assert span.attributes is not None
        assert span.attributes["task_id"] == task_id
        assert [linked.context for linked in span.links] == [link]
        assert logs(capfire, STOPPED_LOG) == []
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("ending", "template", "level"),
        [("failed", FAILED_LOG, WARN), ("cancelled", CANCELLED_LOG, INFO)],
    )
    async def test_a_task_without_a_result_is_logged_at_its_level(
        self,
        capfire: CaptureLogfire,
        ending: Literal["failed", "cancelled"],
        template: str,
        level: int,
    ) -> None:
        scripted = ScriptedStart()
        async with tracked(scripted) as t:
            if ending == "failed":
                await hand_back_failure_when_waiting(t.client, capfire, t.task_id, "no")
            else:
                await cancel_task(t.client, t.task_id)
            snapshot = await outcome(t)

        error = "no" if ending == "failed" else None
        [log] = logs(capfire, template)
        assert snapshot == Snapshot(task_id=t.task_id, status=ending, error=error)
        assert logged_task_ids(capfire, template) == [t.task_id]
        assert levels(capfire, template) == [level]
        assert log.events == ()
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_an_unexpected_error_ends_the_text_failed_and_stays_on_its_span(
        self, capfire: CaptureLogfire
    ) -> None:
        rejecting = RejectTaskReads()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(rejecting)
        async with ending_tasks(mcp), following(mcp) as running:
            stream = running.subscribers.open()
            rejecting.armed = True
            task_id = await running.coordinator.start(TEXT)
            received = await next_snapshot(stream)
            rejecting.armed = False
            read = await running.coordinator.read(task_id)

        [span] = wait_spans(capfire)
        failed = Snapshot(task_id=task_id, status="failed", error="bad params for test")
        assert received == failed
        assert read == failed
        assert exception_types(span) == ["mcp_harness.client.gateway.ServerError"]

    @pytest.mark.asyncio
    async def test_starts_nothing_outside_running(self) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with connect(mcp), Session(lambda: connect(mcp), attempts=1) as session:
            server = TaskServer(session)
            coordinator = Coordinator(server, Agent("test", server), Subscribers())

            with pytest.raises(StoppedError):
                _ = await coordinator.start(TEXT)

    @pytest.mark.asyncio
    async def test_starts_no_wait_when_stopped_during_the_start(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        held = Unanswered()
        mcp.add_middleware(held)
        with tolerate_unclosed_push_stream():
            async with (
                Session(lambda: connect(mcp), attempts=1) as session,
                connect(mcp),
                ending_tasks(mcp),
            ):
                server = TaskServer(session, sleep=FastPolls())
                agent = Agent(ScriptedStart().model, server)
                coordinator = Coordinator(server, agent, Subscribers())
                async with coordinator.running():
                    held.hold("tools/call")
                    starting = asyncio.create_task(coordinator.start(TEXT))
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        _ = await held.held.wait()
                held.release()
                with pytest.raises(StoppedError):
                    _ = await starting
                await settle()

        assert wait_spans(capfire) == []


class TestRead:
    @pytest.mark.asyncio
    async def test_a_completed_task_not_yet_settled_never_reads_as_ended(
        self, capfire: CaptureLogfire
    ) -> None:
        holding = HoldFirstTaskRead()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(holding)
        async with ending_tasks(mcp), following(mcp) as running:
            stream = running.subscribers.open()
            task_id = await running.coordinator.start(TEXT)
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await holding.held.wait()
            await hand_back_when_waiting(running.client, capfire, task_id)
            unsettled = await running.coordinator.read(task_id)
            holding.release.set()
            snapshot = await next_snapshot(stream)
            settled_read = await running.coordinator.read(task_id)

        failed = Snapshot(task_id=task_id, status="failed", error="bad params for test")
        assert unsettled == Snapshot(task_id=task_id, status="working")
        assert snapshot == failed
        assert settled_read == failed

    @pytest.mark.asyncio
    async def test_a_failed_task_not_yet_settled_never_reads_as_ended(
        self, capfire: CaptureLogfire
    ) -> None:
        holding = HoldFirstTaskRead()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(holding)
        async with ending_tasks(mcp), following(mcp) as running:
            stream = running.subscribers.open()
            task_id = await running.coordinator.start(TEXT)
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await holding.held.wait()
            await hand_back_failure_when_waiting(
                running.client, capfire, task_id, "worker gave up"
            )
            unsettled = await running.coordinator.read(task_id)
            holding.release.set()
            snapshot = await next_snapshot(stream)
            settled_read = await running.coordinator.read(task_id)

        failed = Snapshot(task_id=task_id, status="failed", error="bad params for test")
        assert unsettled == Snapshot(task_id=task_id, status="working")
        assert snapshot == failed
        assert settled_read == failed

    @pytest.mark.asyncio
    async def test_a_cancelled_task_not_yet_settled_never_reads_as_ended(
        self, capfire: CaptureLogfire
    ) -> None:
        holding = HoldFirstTaskRead()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(holding)
        async with ending_tasks(mcp), following(mcp) as running:
            stream = running.subscribers.open()
            task_id = await running.coordinator.start(TEXT)
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await holding.held.wait()
            await wait_created(capfire, task_id)
            await cancel_task(running.client, task_id)
            unsettled = await running.coordinator.read(task_id)
            holding.release.set()
            snapshot = await next_snapshot(stream)
            settled_read = await running.coordinator.read(task_id)

        failed = Snapshot(task_id=task_id, status="failed", error="bad params for test")
        assert unsettled == Snapshot(task_id=task_id, status="working")
        assert snapshot == failed
        assert settled_read == failed

    @pytest.mark.asyncio
    async def test_a_text_that_failed_in_an_outage_stays_failed(self) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                held = await serve_holding(mcp)
                async with (
                    session_on(mcp, timeout=STALL_TIMEOUT) as session,
                    Session.http(mcp.url, EventsClientExtension()) as client,
                ):
                    server = TaskServer(session, sleep=FastPolls())
                    subscribers = Subscribers()
                    agent = Agent(ScriptedStart().model, server)
                    coordinator = Coordinator(server, agent, subscribers)
                    async with coordinator.running():
                        stream = subscribers.open()
                        held.hold("tasks/get")
                        task_id = await coordinator.start(TEXT)
                        snapshot = await next_snapshot(stream)
                        held.release()
                        read = await coordinator.read(task_id)
                        server_read = await server.read(task_id)
                        await cancel_task(client, task_id)

        failed = Snapshot(task_id=task_id, status="failed", error=UNREACHABLE)
        assert server_read.status == "working"
        assert snapshot == failed
        assert read == failed


class TestCancel:
    @pytest.mark.asyncio
    async def test_a_working_text_ends_cancelled(self, capfire: CaptureLogfire) -> None:
        async with tracked(ScriptedStart()) as t:
            await t.coordinator.cancel(t.task_id)
            snapshot = await outcome(t)
            read = await t.coordinator.read(t.task_id)

        assert snapshot == cancelled(t.task_id)
        assert read == cancelled(t.task_id)
        assert logged_task_ids(capfire, CANCELLED_LOG) == [t.task_id]

    @pytest.mark.asyncio
    async def test_a_text_that_already_ended_keeps_its_outcome(
        self, capfire: CaptureLogfire
    ) -> None:
        async with tracked(ScriptedStart()) as t:
            await hand_back_when_waiting(t.client, capfire, t.task_id)
            snapshot = await outcome(t)
            await t.coordinator.cancel(t.task_id)
            read = await t.coordinator.read(t.task_id)

        assert snapshot == Snapshot(
            task_id=t.task_id, status="completed", result=RESULT
        )
        assert read == snapshot
