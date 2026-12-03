import asyncio
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from typing import Final

import pytest
from fastmcp_events import EventOccurrence, EventSubscription
from logfire.testing import CaptureLogfire
from opentelemetry.util.types import AttributeValue
from pytest_mock import MockerFixture

from mcp_harness.client_agent.broadcast import (
    Completions,
    CompletionsStoppedError,
)
from mcp_harness.client_agent.connection import open_events_connection
from mcp_harness.client_agent.gateway import McpCompletionSource
from mcp_harness.contract import Task
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.spans import logs
from tests.support.client_agent import (
    ERROR,
    INFO,
    logged_task_ids,
    wait_for_logs,
)
from tests.support.completions import ScriptedServer

RESULT_LOG: Final = "task result {task_id}"
FAILED_LOG: Final = "task result failed {task_id}"
LISTENER_LOG: Final = "completion listener failed"
SETTLE_STEPS: Final = 20
SUBSCRIPTION_ITERATION: Final = "fastmcp_events.EventSubscription.__aiter__"


@asynccontextmanager
async def started(scripted: ScriptedServer) -> AsyncGenerator[Completions]:
    completions = Completions()
    with tolerate_unclosed_push_stream():
        async with (
            open_events_connection(lambda: connect(scripted.mcp), attempts=1) as events,
            completions.running(McpCompletionSource(events)),
        ):
            yield completions


async def follow(
    streams: AsyncExitStack, completions: Completions
) -> AsyncGenerator[Task]:
    return await streams.enter_async_context(aclosing(await completions.open()))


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
        async with started(scripted) as completions, AsyncExitStack() as streams:
            first = await follow(streams, completions)
            second = await follow(streams, completions)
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
        async with started(scripted) as completions, AsyncExitStack() as streams:
            stream = await follow(streams, completions)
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
        async with started(scripted) as completions, AsyncExitStack() as streams:
            stream = await follow(streams, completions)
            await scripted.publish_malformed()
            await wait_for_logs(capfire, LISTENER_LOG, 1)

            received = await next_task(stream)
            with pytest.raises(CompletionsStoppedError):
                _ = await completions.open()

        assert received is None
        assert listener_failures(capfire) == [(ERROR, ["exception"])]

    @pytest.mark.asyncio
    async def test_a_clean_end_with_a_connected_client_ends_the_listener(
        self, capfire: CaptureLogfire, mocker: MockerFixture
    ) -> None:
        scripted = ScriptedServer()
        _ = mocker.patch(SUBSCRIPTION_ITERATION, ends_at_once)
        async with started(scripted) as completions:
            await wait_for_logs(capfire, LISTENER_LOG, 1)

            with pytest.raises(CompletionsStoppedError):
                _ = await completions.open()

        assert listener_failures(capfire) == [(ERROR, [])]

    @pytest.mark.asyncio
    async def test_leaving_stops_the_listener_without_a_failure(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as completions:
            pass

        with pytest.raises(CompletionsStoppedError):
            _ = await completions.open()
        assert logs(capfire, LISTENER_LOG) == []


class TestOpen:
    @pytest.mark.asyncio
    async def test_delivers_each_task_in_order(self) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as completions, AsyncExitStack() as streams:
            stream = await follow(streams, completions)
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
        async with started(scripted) as completions, AsyncExitStack() as streams:
            _ = await scripted.complete("before")
            stream = await follow(streams, completions)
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
        async with started(scripted) as completions, AsyncExitStack() as streams:
            leaving = await follow(streams, completions)
            staying = await follow(streams, completions)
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
        async with started(scripted) as completions:
            stream = await completions.open()
            waiting = asyncio.create_task(next_task(stream))
            await settle()

        assert await waiting is None

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stops_while_it_waits_for_a_fetch(
        self,
    ) -> None:
        scripted = ScriptedServer()
        _ = scripted.hold_fetch()
        async with started(scripted) as completions:
            stream = await completions.open()
            _ = await scripted.complete("a")
            waiting = asyncio.create_task(next_task(stream))
            await settle()

        assert await waiting is None

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stopped_before_its_first_read(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as completions, AsyncExitStack() as streams:
            stream = await follow(streams, completions)
            await scripted.publish_malformed()
            await wait_for_logs(capfire, LISTENER_LOG, 1)

            assert await next_task(stream) is None

    @pytest.mark.asyncio
    async def test_ends_when_its_subscription_ends_cleanly(
        self, mocker: MockerFixture
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as completions, AsyncExitStack() as streams:
            await settle()
            _ = mocker.patch(SUBSCRIPTION_ITERATION, ends_at_once)
            stream = await follow(streams, completions)

            received = await next_task(stream)

        assert received is None

    @pytest.mark.asyncio
    async def test_raises_when_the_listener_stops_while_it_subscribes(
        self, capfire: CaptureLogfire
    ) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as completions:
            gate = scripted.hold_subscribe()
            opening = asyncio.create_task(completions.open())
            await settle()
            await scripted.publish_malformed()
            await wait_for_logs(capfire, LISTENER_LOG, 1)
            gate.set()

            with pytest.raises(CompletionsStoppedError):
                _ = await opening

    @pytest.mark.asyncio
    async def test_raises_before_the_listener_runs(self) -> None:
        with pytest.raises(CompletionsStoppedError):
            _ = await Completions().open()


class TestClose:
    @pytest.mark.asyncio
    async def test_ends_every_open_stream(self) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as completions, AsyncExitStack() as streams:
            opened = [await follow(streams, completions) for _ in range(2)]
            waiting = [asyncio.create_task(next_task(stream)) for stream in opened]
            await settle()

            completions.close()

            assert [await task for task in waiting] == [None, None]

    @pytest.mark.asyncio
    async def test_a_stream_opened_after_closing_ends_at_once(self) -> None:
        scripted = ScriptedServer()
        async with started(scripted) as completions, AsyncExitStack() as streams:
            completions.close()
            stream = await follow(streams, completions)
            _ = await scripted.complete("a")

            received = await next_task(stream)

        assert received is None
