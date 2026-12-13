import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

import pytest
from fastmcp import FastMCP
from fastmcp.client.transports import StreamableHttpTransport
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode
from opentelemetry.util.types import AttributeValue

from mcp_harness.client.broadcast import LOST_TASK, UNREACHABLE, StoppedError, Waits
from mcp_harness.client.gateway import Snapshot, TaskServer
from mcp_harness.contract import Session
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, connect
from tests.spans import error_records, exception_types, logs
from tests.support.client import (
    INFO,
    WARN,
    FastPolls,
    logged_task_ids,
    request_link,
    wait_for_logs,
)
from tests.support.http_server import RestartableMcpServer
from tests.support.sessions import STALL_TIMEOUT, serve_holding, session_on
from tests.support.tasks import (
    RESULT,
    TEXT,
    RejectTaskReads,
    cancel_task,
    ending_tasks,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
)
from tests.support.unreachable import Unanswered

RESULT_LOG: Final = "task result {task_id}"
CANCELLED_LOG: Final = "task cancelled {task_id}"
WAIT_SPAN: Final = "task wait {task_id}"
FAILED_LOG: Final = "task result failed {task_id}"
SETTLE_STEPS: Final = 20
SETTLE: Final = 0.3
LOST_LOG: Final = "task connection lost {task_id}"


async def settle() -> None:
    for _ in range(SETTLE_STEPS):
        await asyncio.sleep(0)


@asynccontextmanager
async def following(
    mcp: FastMCP[None], polls: FastPolls
) -> AsyncGenerator[tuple[Waits, InMemoryClient]]:
    """Waits running on a session to `mcp`, and a client that starts Tasks."""
    waits = Waits(sleep=polls)
    async with (
        Session(lambda: connect(mcp), attempts=1) as session,
        connect(mcp) as client,
        waits.running(TaskServer(session)),
    ):
        yield waits, client


@asynccontextmanager
async def following_http(
    mcp: RestartableMcpServer, polls: FastPolls, *, attempts: int
) -> AsyncGenerator[tuple[Waits, Session[StreamableHttpTransport]]]:
    """Waits running on a session to the restartable `mcp`."""
    waits = Waits(sleep=polls)
    async with (
        session_on(mcp, attempts=attempts, timeout=STALL_TIMEOUT) as session,
        waits.running(TaskServer(session)),
    ):
        yield waits, session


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
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with ending_tasks(mcp, capfire), following(mcp, polls) as (waits, client):
            stream = waits.open()
            _ = await waits.start(client, TEXT, request_link())
            await polled(polls)
        waits.close()
        received = await next_snapshot(stream)

        [span] = wait_spans(capfire)
        assert received is None
        assert span.end_time is not None
        assert span.status.status_code is StatusCode.UNSET
        assert exception_types(span) == []
        assert error_records(capfire) == []


class TestStart:
    @pytest.mark.asyncio
    async def test_follows_a_task_to_its_result(self, capfire: CaptureLogfire) -> None:
        polls = FastPolls()
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        link = request_link()
        async with following(mcp, polls) as (waits, client):
            stream = waits.open()
            task_id = await waits.start(client, TEXT, link)
            await polled(polls)
            await hand_back_when_waiting(client, capfire, task_id)
            received = await next_snapshot(stream)

        [span] = wait_spans(capfire)
        assert received == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert logged_task_ids(capfire, RESULT_LOG) == [task_id]
        assert levels(capfire, RESULT_LOG) == [INFO]
        assert polls.seconds
        assert set(polls.seconds) == {5.0}
        assert span.parent is None
        assert span.attributes is not None
        assert span.attributes["task_id"] == task_id
        assert [linked.context for linked in span.links] == [link]
        assert error_records(capfire) == []

    @pytest.mark.asyncio
    async def test_reports_a_handed_back_failure_as_a_warning(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            stream = waits.open()
            task_id = await waits.start(client, TEXT, request_link())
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
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            stream = waits.open()
            task_id = await waits.start(client, TEXT, request_link())
            await cancel_task(client, task_id)
            received = await next_snapshot(stream)

        assert received == Snapshot(task_id=task_id, status="cancelled")
        assert logged_task_ids(capfire, CANCELLED_LOG) == [task_id]
        assert levels(capfire, CANCELLED_LOG) == [INFO]

    @pytest.mark.asyncio
    async def test_ends_a_task_failed_on_a_servers_own_error(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        rejecting = RejectTaskReads()
        mcp.add_middleware(rejecting)
        async with ending_tasks(mcp, capfire), following(mcp, polls) as (waits, client):
            stream = waits.open()
            rejecting.armed = True
            task_id = await waits.start(client, TEXT, request_link())
            received = await next_snapshot(stream)
            await wait_for_logs(capfire, WAIT_SPAN, 1)
            polled_at_the_end = len(polls.seconds)
            await settle()

        [span] = wait_spans(capfire)
        assert received == Snapshot(
            task_id=task_id, status="failed", error="bad params for test"
        )
        assert logged_task_ids(capfire, FAILED_LOG) == [task_id]
        assert levels(capfire, FAILED_LOG) == [WARN]
        assert len(polls.seconds) == polled_at_the_end
        assert span.status.status_code is StatusCode.ERROR
        assert exception_types(span) == ["mcp.shared.exceptions.MCPError"]

    @pytest.mark.asyncio
    async def test_starts_nothing_outside_running(self) -> None:
        mcp = create_server()
        async with connect(mcp) as client:
            with pytest.raises(StoppedError):
                _ = await Waits().start(client, TEXT, request_link())

    @pytest.mark.asyncio
    async def test_starts_no_wait_when_the_waits_stopped_during_the_start(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        held = Unanswered()
        mcp.add_middleware(held)
        waits = Waits(sleep=FastPolls())
        async with (
            Session(lambda: connect(mcp), attempts=1) as session,
            connect(mcp) as client,
            ending_tasks(mcp, capfire),
        ):
            async with waits.running(TaskServer(session)):
                held.hold("tools/call")
                starting = asyncio.create_task(
                    waits.start(client, TEXT, request_link())
                )
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await held.held.wait()
            held.release()
            with pytest.raises(StoppedError):
                _ = await starting
            await settle()

        assert wait_spans(capfire) == []

    @pytest.mark.asyncio
    async def test_follows_a_task_through_a_lost_connection(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            async with (
                following_http(mcp, polls, attempts=3) as (waits, _session),
                Session.http(mcp.url) as client,
            ):
                stream = waits.open()
                held.hold("tasks/get", 1)
                task_id = await waits.start(client, TEXT, request_link())
                await wait_for_logs(capfire, LOST_LOG, 1)
                await hand_back_when_waiting(client, capfire, task_id)
                received = await next_snapshot(stream)

        [span] = wait_spans(capfire)
        assert received == Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert logged_task_ids(capfire, LOST_LOG) == [task_id]
        assert levels(capfire, LOST_LOG) == [WARN]
        [lost] = logs(capfire, LOST_LOG)
        wait_context = span.get_span_context()
        assert wait_context is not None
        assert lost.events == ()
        assert lost.parent is not None
        assert lost.parent.span_id == wait_context.span_id
        assert span.status.status_code is StatusCode.UNSET
        assert exception_types(span) == []

    @pytest.mark.asyncio
    async def test_reports_a_task_the_server_forgot(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        async with RestartableMcpServer() as mcp:
            _ = await serve_holding(mcp)
            async with (
                following_http(mcp, polls, attempts=3) as (waits, _session),
                Session.http(mcp.url) as client,
            ):
                stream = waits.open()
                task_id = await waits.start(client, TEXT, request_link())
                async with polls.between():
                    await mcp.stop()
                    await mcp.start()
                received = await next_snapshot(stream)

        [span] = wait_spans(capfire)
        assert received == Snapshot(task_id=task_id, status="failed", error=LOST_TASK)
        assert logged_task_ids(capfire, FAILED_LOG) == [task_id]
        assert levels(capfire, FAILED_LOG) == [WARN]
        assert logs(capfire, LOST_LOG) == []
        assert span.status.status_code is StatusCode.UNSET
        assert exception_types(span) == []

    @pytest.mark.asyncio
    async def test_reports_an_unreachable_server_once_and_stops(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        async with RestartableMcpServer() as mcp:
            held = await serve_holding(mcp)
            async with (
                following_http(mcp, polls, attempts=2) as (waits, _session),
                Session.http(mcp.url) as client,
            ):
                stream = waits.open()
                task_id = await waits.start(client, TEXT, request_link())
                async with polls.between():
                    held.hold("tasks/get")
                received = await next_snapshot(stream)
                polled_at_the_end = held.seen["tasks/get"]
                await asyncio.sleep(SETTLE)
                polled_later = held.seen["tasks/get"]

        [span] = wait_spans(capfire)
        assert received == Snapshot(task_id=task_id, status="failed", error=UNREACHABLE)
        assert logged_task_ids(capfire, LOST_LOG) == [task_id, task_id]
        assert logged_task_ids(capfire, FAILED_LOG) == [task_id]
        assert polled_later == polled_at_the_end
        assert span.status.status_code is StatusCode.UNSET
        assert exception_types(span) == []


class TestOpen:
    @pytest.mark.asyncio
    async def test_every_open_stream_gets_each_outcome(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            streams = [waits.open(), waits.open()]
            task_id = await waits.start(client, TEXT, request_link())
            await hand_back_when_waiting(client, capfire, task_id)
            received = [await next_snapshot(stream) for stream in streams]

        expected = Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert received == [expected, expected]

    @pytest.mark.asyncio
    async def test_a_stream_gets_only_what_is_published_after_it_opened(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            early = waits.open()
            before = await waits.start(client, TEXT, request_link())
            await hand_back_when_waiting(client, capfire, before)
            _ = await next_snapshot(early)
            late = waits.open()
            after = await waits.start(client, TEXT, request_link())
            await hand_back_when_waiting(client, capfire, after)
            received = await next_snapshot(late)

        assert received is not None
        assert received.task_id == after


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
