import asyncio
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from typing import Final

import logfire
import pytest
from fastmcp import FastMCP
from fastmcp_events import EventOccurrence, EventSubscription
from logfire.testing import CaptureLogfire
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanContext, StatusCode
from opentelemetry.util.types import AttributeValue
from pytest_mock import MockerFixture

from mcp_harness.client.broadcast import (
    Listener,
    StoppedError,
    Waits,
)
from mcp_harness.client.gateway import Snapshot, TaskServer
from mcp_harness.contract import Session, Task
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, connect
from tests.spans import error_records, exception_types, logs
from tests.support.client import (
    ERROR,
    INFO,
    WARN,
    FastPolls,
    logged_task_ids,
    wait_for_logs,
)
from tests.support.completions import ScriptedServer, started
from tests.support.tasks import (
    RESULT,
    TEXT,
    cancel_task,
    hand_back,
    hand_back_failure,
)

RESULT_LOG: Final = "task result {task_id}"
CANCELLED_LOG: Final = "task cancelled {task_id}"
WAIT_SPAN: Final = "task wait {task_id}"
FAILED_LOG: Final = "task result failed {task_id}"
LISTENER_LOG: Final = "completion listener failed"
SETTLE_STEPS: Final = 20
SUBSCRIPTION_ITERATION: Final = "fastmcp_events.EventSubscription.__aiter__"


async def follow(streams: AsyncExitStack, listener: Listener) -> AsyncGenerator[Task]:
    return await streams.enter_async_context(aclosing(await listener.open()))


async def settle() -> None:
    for _ in range(SETTLE_STEPS):
        await asyncio.sleep(0)


async def next_task(stream: AsyncGenerator[Task]) -> Task | None:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await anext(stream, None)


def listener_failures(
    capfire: CaptureLogfire,
) -> list[tuple[AttributeValue | None, list[str]]]:
    return [
        (
            log.attributes["logfire.level_num"] if log.attributes is not None else None,
            [event.name for event in log.events],
        )
        for log in logs(capfire, LISTENER_LOG)
    ]


async def ends_at_once(
    _subscription: EventSubscription,
) -> AsyncGenerator[EventOccurrence]:
    for occurrence in tuple[EventOccurrence, ...]():
        yield occurrence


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


def request_link() -> SpanContext:
    with logfire.span("request"):
        return trace.get_current_span().get_span_context()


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
    async def test_each_completion_is_fetched_and_logged_once_without_streams(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted):
            _ = await scripted.complete("a")
            await wait_for_logs(capfire, RESULT_LOG, 1)

        [log] = logs(capfire, RESULT_LOG)
        assert log.attributes is not None
        assert log.attributes["logfire.level_num"] == INFO
        assert log.attributes["logfire.msg"] == "task result a"
        assert scripted.get_calls == ["a"]
        assert logs(capfire, LISTENER_LOG) == []

    @pytest.mark.asyncio
    async def test_a_repeated_id_is_fetched_once(self, capfire: CaptureLogfire) -> None:
        scripted = ScriptedServer()
        async with started(scripted):
            _ = await scripted.complete("a")
            await scripted.publish("a", event_id="again")
            _ = await scripted.complete("b")
            await wait_for_logs(capfire, RESULT_LOG, 2)

        assert scripted.get_calls == ["a", "b"]
        assert logged_task_ids(capfire, RESULT_LOG) == ["a", "b"]

    @pytest.mark.asyncio
    async def test_a_task_is_fetched_once_for_every_stream(self) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener, AsyncExitStack() as streams:
            first = await follow(streams, listener)
            second = await follow(streams, listener)
            expected = await scripted.complete("a")

            received = [await next_task(first), await next_task(second)]

        assert received == [expected, expected]
        assert scripted.get_calls == ["a"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("unreadable", [[], ["bad"]], ids=["missing", "read"])
    async def test_a_task_whose_fetch_fails_is_skipped(
        self, capfire: CaptureLogfire, unreadable: list[str]
    ) -> None:
        scripted = ScriptedServer()
        scripted.unreadable.update(unreadable)
        async with started(scripted) as listener, AsyncExitStack() as streams:
            stream = await follow(streams, listener)
            await scripted.publish("bad")
            good = await scripted.complete("good")

            received = await next_task(stream)

        [failure] = logs(capfire, FAILED_LOG)
        assert failure.attributes is not None
        assert failure.attributes["logfire.level_num"] == ERROR
        assert failure.attributes["task_id"] == "bad"
        assert [event.name for event in failure.events] == ["exception"]
        assert received == good
        assert logged_task_ids(capfire, RESULT_LOG) == ["good"]
        assert logs(capfire, LISTENER_LOG) == []

    @pytest.mark.asyncio
    async def test_a_failure_with_a_connected_client_ends_the_listener(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener, AsyncExitStack() as streams:
            stream = await follow(streams, listener)
            await scripted.publish_malformed()
            await wait_for_logs(capfire, LISTENER_LOG, 1)

            received = await next_task(stream)
            with pytest.raises(StoppedError):
                _ = await listener.open()

        assert received is None
        assert listener_failures(capfire) == [(ERROR, ["exception"])]

    @pytest.mark.asyncio
    async def test_a_clean_end_with_a_connected_client_ends_the_listener(
        self, capfire: CaptureLogfire, mocker: MockerFixture
    ) -> None:
        scripted = ScriptedServer()
        _ = mocker.patch(SUBSCRIPTION_ITERATION, ends_at_once)
        async with started(scripted) as listener:
            await wait_for_logs(capfire, LISTENER_LOG, 1)

            with pytest.raises(StoppedError):
                _ = await listener.open()

        assert listener_failures(capfire) == [(ERROR, [])]

    @pytest.mark.asyncio
    async def test_leaving_stops_the_listener_without_a_failure(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener:
            pass

        with pytest.raises(StoppedError):
            _ = await listener.open()
        assert logs(capfire, LISTENER_LOG) == []

    @pytest.mark.asyncio
    async def test_ends_every_wait_without_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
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
            _ = await hand_back(client, task_id)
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
            _ = await hand_back_failure(client, task_id, "x")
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
    async def test_a_failed_wait_is_recorded_on_its_span(
        self, capfire: CaptureLogfire
    ) -> None:
        polls = FastPolls()
        started_on = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        asked = create_server()
        waits = Waits(sleep=polls)
        async with (
            Session(lambda: connect(asked), attempts=1) as session,
            connect(started_on) as client,
            waits.running(TaskServer(session)),
        ):
            _ = await waits.start(client, TEXT, request_link())
            await wait_for_logs(capfire, WAIT_SPAN, 1)

        [span] = wait_spans(capfire)
        assert span.status.status_code is StatusCode.ERROR
        assert exception_types(span) == ["mcp.shared.exceptions.MCPError"]

    @pytest.mark.asyncio
    async def test_starts_nothing_outside_running(self) -> None:
        mcp = create_server()
        async with connect(mcp) as client:
            with pytest.raises(StoppedError):
                _ = await Waits().start(client, TEXT, request_link())


class TestOpen:
    @pytest.mark.asyncio
    async def test_delivers_each_task_in_order(self) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener, AsyncExitStack() as streams:
            stream = await follow(streams, listener)
            first = await scripted.complete("a")
            second = await scripted.complete("b")

            received = [await next_task(stream), await next_task(stream)]

        assert received == [first, second]

    @pytest.mark.asyncio
    async def test_shows_only_what_completes_after_it_opened(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedServer()
        gate = scripted.hold_fetch()
        async with started(scripted) as listener, AsyncExitStack() as streams:
            _ = await scripted.complete("before")
            stream = await follow(streams, listener)
            during = await scripted.complete("during")
            gate.set()

            received = await next_task(stream)
            await wait_for_logs(capfire, RESULT_LOG, 2)

        assert received == during
        assert logged_task_ids(capfire, RESULT_LOG) == ["before", "during"]

    @pytest.mark.asyncio
    async def test_a_stream_that_leaves_does_not_cancel_the_others_result(
        self,
    ) -> None:
        scripted = ScriptedServer()
        gate = scripted.hold_fetch()
        async with started(scripted) as listener, AsyncExitStack() as streams:
            leaving = await follow(streams, listener)
            staying = await follow(streams, listener)
            expected = await scripted.complete("a")
            waiting = asyncio.create_task(anext(leaving))
            await settle()

            _ = waiting.cancel()
            await settle()
            gate.set()
            received = await next_task(staying)

        assert received == expected
        assert waiting.cancelled()

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stops_while_it_waits_for_an_event(
        self,
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener:
            stream = await listener.open()
            waiting = asyncio.create_task(next_task(stream))
            await settle()

        assert await waiting is None

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stops_while_it_waits_for_a_fetch(
        self,
    ) -> None:
        scripted = ScriptedServer()
        _ = scripted.hold_fetch()
        async with started(scripted) as listener:
            stream = await listener.open()
            _ = await scripted.complete("a")
            waiting = asyncio.create_task(next_task(stream))
            await settle()

        assert await waiting is None

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stopped_before_its_first_read(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener, AsyncExitStack() as streams:
            stream = await follow(streams, listener)
            await scripted.publish_malformed()
            await wait_for_logs(capfire, LISTENER_LOG, 1)

            assert await next_task(stream) is None

    @pytest.mark.asyncio
    async def test_ends_when_its_subscription_ends_cleanly(
        self, mocker: MockerFixture
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener, AsyncExitStack() as streams:
            await settle()
            _ = mocker.patch(SUBSCRIPTION_ITERATION, ends_at_once)
            stream = await follow(streams, listener)

            received = await next_task(stream)

        assert received is None

    @pytest.mark.asyncio
    async def test_raises_when_the_listener_stops_while_it_subscribes(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener:
            gate = scripted.hold_subscribe()
            opening = asyncio.create_task(listener.open())
            await settle()
            await scripted.publish_malformed()
            await wait_for_logs(capfire, LISTENER_LOG, 1)
            gate.set()

            with pytest.raises(StoppedError):
                _ = await opening

    @pytest.mark.asyncio
    async def test_raises_before_the_listener_runs(self) -> None:
        with pytest.raises(StoppedError):
            _ = await Listener().open()

    @pytest.mark.asyncio
    async def test_every_open_stream_gets_each_outcome(self) -> None:
        polls = FastPolls()
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            streams = [waits.open(), waits.open()]
            task_id = await waits.start(client, TEXT, request_link())
            _ = await hand_back(client, task_id)
            received = [await next_snapshot(stream) for stream in streams]

        expected = Snapshot(task_id=task_id, status="completed", result=RESULT)
        assert received == [expected, expected]

    @pytest.mark.asyncio
    async def test_a_stream_gets_only_what_is_published_after_it_opened(
        self,
    ) -> None:
        polls = FastPolls()
        mcp = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with following(mcp, polls) as (waits, client):
            early = waits.open()
            before = await waits.start(client, TEXT, request_link())
            _ = await hand_back(client, before)
            _ = await next_snapshot(early)
            late = waits.open()
            after = await waits.start(client, TEXT, request_link())
            _ = await hand_back(client, after)
            received = await next_snapshot(late)

        assert received is not None
        assert received.task_id == after


class TestClose:
    @pytest.mark.asyncio
    async def test_ends_every_open_stream(self) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener, AsyncExitStack() as streams:
            opened = [await follow(streams, listener) for _ in range(2)]
            waiting = [asyncio.create_task(next_task(stream)) for stream in opened]
            await settle()

            listener.close()

            assert [await task for task in waiting] == [None, None]

    @pytest.mark.asyncio
    async def test_a_stream_opened_after_closing_ends_at_once(self) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as listener, AsyncExitStack() as streams:
            listener.close()
            stream = await follow(streams, listener)
            _ = await scripted.complete("a")

            received = await next_task(stream)

        assert received is None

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
