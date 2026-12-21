import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

import logfire
import pytest
from fastmcp import FastMCP
from fastmcp.client.transports import FastMCPTransport
from logfire.testing import CaptureLogfire
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode
from opentelemetry.util.types import AttributeValue

from mcp_harness.client.broadcast import StoppedError, Waits
from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.gateway import Snapshot, TaskServer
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
from tests.support.streams import Relayed, Tracked, relaying
from tests.support.tasks import (
    RESULT,
    TEXT,
    cancel_task,
    ending_tasks,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
    start_task,
)
from tests.support.unreachable import Unanswered

RESULT_LOG: Final = "task result {task_id}"
CANCELLED_LOG: Final = "task cancelled {task_id}"
FOLLOWED: Final = "task endings followed {event_type}"
WOKEN_LOG: Final = "task woken {task_id}"
WAIT_SPAN: Final = "task wait {task_id}"
FAILED_LOG: Final = "task result failed {task_id}"
_STOPPED_LOG: Final = "task wait stopped {task_id}"
SETTLE_STEPS: Final = 20
SETTLE: Final = 0.3


async def settle() -> None:
    for _ in range(SETTLE_STEPS):
        await asyncio.sleep(0)


def coordinated(server: TaskServer) -> tuple[TaskServer, Coordinator]:
    return server, Coordinator(server, Reviewer(ScriptedReview().model))


@asynccontextmanager
async def following(
    mcp: FastMCP[None], polls: FastPolls
) -> AsyncGenerator[tuple[Waits, InMemoryClient]]:
    """Waits running on a session to `mcp`, and a client that starts Tasks."""
    waits = Waits()
    with tolerate_unclosed_push_stream():
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            waits.running(*coordinated(TaskServer(session, sleep=polls))),
        ):
            yield waits, client


async def next_snapshot(stream: AsyncGenerator[Snapshot]) -> Snapshot | None:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await anext(stream, None)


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


class TestRunning:
    @pytest.mark.asyncio
    async def test_ends_every_wait_without_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with (
            ending_tasks(mcp, capfire),
            following(mcp, polls) as (waits, _client),
        ):
            stream = waits.open()
            task_id = await waits.start(TEXT)
            await polled(polls)
        waits.close()
        received = await next_snapshot(stream)

        [span] = wait_spans(capfire)
        [stopped] = logs(capfire, _STOPPED_LOG)
        assert received is None
        assert logged_task_ids(capfire, _STOPPED_LOG) == [task_id]
        assert levels(capfire, _STOPPED_LOG) == [WARN]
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
        tracked: list[Tracked[FastMCPTransport]] = []

        def open_tracked(
            client: InMemoryClient, name: str, *, cursor: str | None
        ) -> Tracked[FastMCPTransport]:
            tracked.append(Tracked(client, name, cursor=cursor))
            return tracked[-1]

        monkeypatch.setattr(Subscription, "open", open_tracked)
        async with following(mcp, polls) as (waits, _client):
            await wait_for_logs(capfire, FOLLOWED, 3)
            _ = await waits.start(TEXT)
            await polled(polls)

        spans = logs(capfire, "task endings {event_type}")
        assert len(tracked) == 3
        assert all(feed.released for feed in tracked)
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
        async with following(mcp, polls) as (waits, client), connect(mcp) as other:
            stream = waits.open()
            await wait_for_logs(capfire, FOLLOWED, 3)
            polls.arm()
            local = await waits.start(TEXT)
            await polls.entered()
            foreign = await start_task(other, TEXT)
            await hand_back_when_waiting(other, capfire, foreign.task_id)
            await relays[0].delivered(f"{foreign.task_id}:ended")
            await hand_back_when_waiting(client, capfire, local)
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
        async with following(mcp, polls) as (waits, client):
            stream = waits.open()
            polls.arm()
            task_id = await waits.start(TEXT)
            await polls.entered()
            await hand_back_when_waiting(client, capfire, task_id)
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
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_follows_a_task_to_its_result(self, capfire: CaptureLogfire) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            stream = waits.open()
            with logfire.span("request"):
                link = trace.get_current_span().get_span_context()
                task_id = await waits.start(TEXT)
            await polled(polls)
            await hand_back_when_waiting(client, capfire, task_id)
            received = await next_snapshot(stream)

        [span] = wait_spans(capfire)
        assert received == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert logged_task_ids(capfire, RESULT_LOG) == [task_id]
        assert levels(capfire, RESULT_LOG) == [INFO]
        assert span.parent is None
        assert span.attributes is not None
        assert span.attributes["task_id"] == task_id
        assert [linked.context for linked in span.links] == [link]
        assert logs(capfire, _STOPPED_LOG) == []
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_reports_a_handed_back_failure_as_a_warning(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            stream = waits.open()
            task_id = await waits.start(TEXT)
            await hand_back_failure_when_waiting(client, capfire, task_id, "x")
            received = await next_snapshot(stream)

        [log] = logs(capfire, FAILED_LOG)
        assert received == Snapshot(task_id=task_id, status="failed", error="x")
        assert logged_task_ids(capfire, FAILED_LOG) == [task_id]
        assert levels(capfire, FAILED_LOG) == [WARN]
        assert log.events == ()
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_ends_with_a_cancelled_task(self, capfire: CaptureLogfire) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            stream = waits.open()
            task_id = await waits.start(TEXT)
            await cancel_task(client, task_id)
            received = await next_snapshot(stream)

        assert received == Snapshot(task_id=task_id, status="cancelled")
        assert logged_task_ids(capfire, CANCELLED_LOG) == [task_id]
        assert levels(capfire, CANCELLED_LOG) == [INFO]

    @pytest.mark.asyncio
    async def test_starts_nothing_outside_running(self) -> None:
        with pytest.raises(StoppedError):
            _ = await Waits().start(TEXT)

    @pytest.mark.asyncio
    async def test_starts_no_wait_when_the_waits_stopped_during_the_start(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        held = Unanswered()
        mcp.add_middleware(held)
        waits = Waits()
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp),
            ending_tasks(mcp, capfire),
        ):
            async with waits.running(
                *coordinated(TaskServer(session, sleep=FastPolls()))
            ):
                held.hold("tools/call")
                starting = asyncio.create_task(waits.start(TEXT))
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await held.held.wait()
            held.release()
            with pytest.raises(StoppedError):
                _ = await starting
            await settle()

        assert wait_spans(capfire) == []


class TestOpen:
    @pytest.mark.asyncio
    async def test_every_open_stream_gets_each_outcome(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            streams = [waits.open(), waits.open()]
            task_id = await waits.start(TEXT)
            await hand_back_when_waiting(client, capfire, task_id)
            received = [await next_snapshot(stream) for stream in streams]

        expected = Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert received == [expected, expected]


class TestClose:
    @pytest.mark.asyncio
    async def test_ends_every_open_waits_stream(self) -> None:
        waits = Waits()
        streams = [waits.open(), waits.open()]
        waiting = [asyncio.create_task(next_snapshot(stream)) for stream in streams]
        await settle()

        waits.close()

        assert [await task for task in waiting] == [None, None]

    @pytest.mark.asyncio
    async def test_a_waits_stream_opened_after_closing_ends_at_once(self) -> None:
        waits = Waits()
        waits.close()

        received = await next_snapshot(waits.open())

        assert received is None
