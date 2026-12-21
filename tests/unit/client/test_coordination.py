import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final, Literal

import logfire
import pytest
from fastmcp import FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode
from opentelemetry.util.types import AttributeValue

from mcp_harness.client import gateway
from mcp_harness.client.broadcast import Subscribers
from mcp_harness.client.coordination import Coordinator, StoppedError
from mcp_harness.client.gateway import UNREACHABLE, Snapshot, TaskServer
from mcp_harness.client.review import Reviewer
from mcp_harness.contract import TASK_COMPLETED, Session, Subscription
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
    ScriptedReview,
    logged_task_ids,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer, serve_holding
from tests.support.sessions import STALL_TIMEOUT, session_on
from tests.support.streams import Relayed, Tracked, relaying
from tests.support.tasks import (
    CREATED,
    RESULT,
    TEXT,
    RejectTaskReads,
    cancel_task,
    ending_tasks,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
    start_task,
)
from tests.support.unreachable import REJECTED, Rejecting, Unanswered

REVIEW_FAILED: Final = "review failed {task_id}"
REVISION_FAILED: Final = "revision failed {task_id}"
FEEDBACK: Final = "Name both."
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
    scripted: ScriptedReview | None = None,
) -> AsyncGenerator[Following]:
    with tolerate_unclosed_push_stream():
        async with (
            connect(mcp) as client,
            Session(lambda: connect(mcp), attempts=1) as session,
        ):
            server = TaskServer(session, sleep=polls or FastPolls())
            subscribers = Subscribers()
            reviewer = Reviewer((scripted or ScriptedReview()).model)
            coordinator = Coordinator(server, reviewer, subscribers)
            async with coordinator.running():
                yield Following(mcp, server, client, coordinator, subscribers)


@asynccontextmanager
async def tracked(scripted: ScriptedReview) -> AsyncGenerator[Started]:
    mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    async with ending_tasks(mcp), following(mcp, scripted=scripted) as running:
        stream = running.subscribers.open()
        task_id = await running.coordinator.start(TEXT)
        yield Started(running, stream, task_id)


@asynccontextmanager
async def under_review(
    capfire: CaptureLogfire, scripted: ScriptedReview
) -> AsyncGenerator[Started]:
    """A completed original whose held review has been asked."""
    async with tracked(scripted) as t:
        await hand_back_when_waiting(t.client, capfire, t.task_id)
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await scripted.entered.wait()
        yield t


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


def revision_of(capfire: CaptureLogfire, task_id: str) -> str:
    [revision] = [each for each in logged_task_ids(capfire, CREATED) if each != task_id]
    return revision


def cancelled(task_id: str) -> Snapshot:
    return Snapshot(task_id=task_id, status="cancelled")


def attributes(records: list[ReadableSpan]) -> list[tuple[AttributeValue | None, ...]]:
    return [
        tuple(
            (record.attributes or {}).get(name)
            for name in ("logfire.level_num", "task_id", "reason", "revision_id")
        )
        for record in records
    ]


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
        async with following(mcp, polls) as running:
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
        relays: list[Relayed[FastMCPTransport]] = relaying(monkeypatch, TASK_COMPLETED)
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
        assert woken.attributes["event_type"] == "task.completed"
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
    async def test_every_open_stream_gets_the_outcome(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp) as running:
            streams = [running.subscribers.open(), running.subscribers.open()]
            task_id = await running.coordinator.start(TEXT)
            await hand_back_when_waiting(running.client, capfire, task_id)
            received = [await next_snapshot(stream) for stream in streams]

        expected = Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert received == [expected, expected]

    @pytest.mark.asyncio
    async def test_reports_a_handed_back_failure_as_a_warning(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp) as running:
            stream = running.subscribers.open()
            task_id = await running.coordinator.start(TEXT)
            await hand_back_failure_when_waiting(running.client, capfire, task_id, "x")
            received = await next_snapshot(stream)

        [log] = logs(capfire, FAILED_LOG)
        assert received == Snapshot(task_id=task_id, status="failed", error="x")
        assert logged_task_ids(capfire, FAILED_LOG) == [task_id]
        assert levels(capfire, FAILED_LOG) == [WARN]
        assert log.events == ()
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_ends_with_a_cancelled_task(self, capfire: CaptureLogfire) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp) as running:
            stream = running.subscribers.open()
            task_id = await running.coordinator.start(TEXT)
            await cancel_task(running.client, task_id)
            received = await next_snapshot(stream)

        assert received == Snapshot(task_id=task_id, status="cancelled")
        assert logged_task_ids(capfire, CANCELLED_LOG) == [task_id]
        assert levels(capfire, CANCELLED_LOG) == [INFO]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ending", ["failed", "cancelled"])
    async def test_an_original_without_a_result_is_not_reviewed(
        self, capfire: CaptureLogfire, ending: Literal["failed", "cancelled"]
    ) -> None:
        scripted = ScriptedReview()
        async with tracked(scripted) as t:
            if ending == "failed":
                await hand_back_failure_when_waiting(t.client, capfire, t.task_id, "no")
            else:
                await cancel_task(t.client, t.task_id)
            snapshot = await outcome(t)

        error = "no" if ending == "failed" else None
        assert snapshot == Snapshot(task_id=t.task_id, status=ending, error=error)
        assert scripted.prompts == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", ["failed", "rejected-start"])
    async def test_a_failed_revision_fails_the_text(
        self, capfire: CaptureLogfire, failure: Literal["failed", "rejected-start"]
    ) -> None:
        scripted = ScriptedReview(FEEDBACK, held=True)
        revision = None
        async with under_review(capfire, scripted) as t:
            if failure == "rejected-start":
                t.mcp.add_middleware(Rejecting("tools/call"))
            scripted.release.set()
            if failure == "failed":
                await wait_for_logs(capfire, CREATED, 2)
                revision = revision_of(capfire, t.task_id)
                await hand_back_failure_when_waiting(t.client, capfire, revision, "no")
            snapshot = await outcome(t)

        reason = "no" if failure == "failed" else REJECTED
        assert snapshot == Snapshot(
            task_id=t.task_id, status="failed", error=f"revision failed: {reason}"
        )
        assert attributes(logs(capfire, REVISION_FAILED)) == [
            (WARN, t.task_id, reason, revision)
        ]

    @pytest.mark.asyncio
    async def test_a_servers_own_error_on_a_followed_revision_fails_the_text(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedReview(FEEDBACK, held=True)
        rejecting = RejectTaskReads()
        async with under_review(capfire, scripted) as t:
            t.mcp.add_middleware(rejecting)
            scripted.release.set()
            await wait_for_logs(capfire, CREATED, 2)
            revision = revision_of(capfire, t.task_id)
            rejecting.armed = True
            snapshot = await outcome(t)
            rejecting.armed = False

        assert snapshot == Snapshot(
            task_id=t.task_id,
            status="failed",
            error="revision failed: bad params for test",
        )
        assert attributes(logs(capfire, REVISION_FAILED)) == [
            (WARN, t.task_id, "bad params for test", revision)
        ]

    @pytest.mark.asyncio
    async def test_an_unexpected_error_ends_the_text_failed_and_stays_on_its_span(
        self, capfire: CaptureLogfire
    ) -> None:
        rejecting = RejectTaskReads()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        mcp.add_middleware(rejecting)
        async with following(mcp) as running:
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
            coordinator = Coordinator(
                TaskServer(session), Reviewer("test"), Subscribers()
            )

            with pytest.raises(StoppedError):
                _ = await coordinator.start(TEXT)

    @pytest.mark.asyncio
    async def test_starts_no_wait_when_stopped_during_the_start(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        held = Unanswered()
        mcp.add_middleware(held)
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp),
            ending_tasks(mcp),
        ):
            coordinator = Coordinator(
                TaskServer(session, sleep=FastPolls()),
                Reviewer(ScriptedReview().model),
                Subscribers(),
            )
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
                    coordinator = Coordinator(server, Reviewer("test"), subscribers)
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

    @pytest.mark.asyncio
    async def test_a_failed_review_reads_as_failed(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedReview(error=RuntimeError("model down"))
        async with tracked(scripted) as t:
            await hand_back_when_waiting(t.client, capfire, t.task_id)
            snapshot = await outcome(t)
            read = await t.coordinator.read(t.task_id)

        failed = Snapshot(
            task_id=t.task_id, status="failed", error="review failed: model down"
        )
        assert snapshot == failed
        assert read == failed
        [warning] = logs(capfire, REVIEW_FAILED)
        assert attributes([warning]) == [(WARN, t.task_id, "model down", None)]
        assert not warning.events


class TestCancel:
    @pytest.mark.asyncio
    async def test_during_the_review_ends_cancelled(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedReview(FEEDBACK, held=True)
        async with under_review(capfire, scripted) as t:
            await t.coordinator.cancel(t.task_id)
            snapshot = await outcome(t)
            read = await t.coordinator.read(t.task_id)

        assert snapshot == cancelled(t.task_id)
        assert read == cancelled(t.task_id)
        assert logged_task_ids(capfire, CREATED) == [t.task_id]
        assert logs(capfire, REVIEW_FAILED) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("answer", ["answered", "lost"])
    async def test_during_the_start_of_a_revision_ends_cancelled(
        self,
        capfire: CaptureLogfire,
        monkeypatch: pytest.MonkeyPatch,
        answer: Literal["answered", "lost"],
    ) -> None:
        if answer == "lost":
            monkeypatch.setattr(gateway, "TIMEOUT_SECONDS", 0.3)
        scripted = ScriptedReview(FEEDBACK, held=True)
        held = Unanswered()
        async with under_review(capfire, scripted) as t:
            t.mcp.add_middleware(held)
            held.hold("tools/call", 1)
            scripted.release.set()
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await held.held.wait()
            await t.coordinator.cancel(t.task_id)
            if answer == "answered":
                held.release()
            snapshot = await outcome(t)
            revisions: list[str] = []
            if answer == "answered":
                revision = revision_of(capfire, t.task_id)
                revisions.append((await t.server.read(revision)).status)
            held.release()

        assert snapshot == cancelled(t.task_id)
        assert revisions == (["cancelled"] if answer == "answered" else [])
        assert held.seen["tools/call"] == 1
        assert logs(capfire, REVISION_FAILED) == []
