import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

import pytest
from fastmcp.exceptions import ToolError
from logfire.testing import CaptureLogfire
from opentelemetry.util.types import AttributeValue

from mcp_harness.client_agent.completions import (
    Completions,
    CompletionsStoppedError,
)
from mcp_harness.client_agent.connection import (
    PROTOCOL_ERROR,
    RETRY_INTERVAL_SECONDS,
    McpUnavailableError,
    ServerLostError,
    Sleep,
)
from mcp_harness.contract import Task
from tests.conftest import EVENT_TIMEOUT
from tests.spans import logs
from tests.support.client_agent import (
    ERROR,
    INFO,
    logged_task_ids,
    wait_for_logs,
)
from tests.support.completion_source import InMemoryCompletionSource

RESULT_LOG: Final = "task result {task_id}"
FAILED_LOG: Final = "task result failed {task_id}"
LISTENER_LOG: Final = "completion listener failed"
SETTLE_STEPS: Final = 20

FETCH_ERRORS: Final = [
    pytest.param(ToolError("unreadable"), id="tool"),
    pytest.param(PROTOCOL_ERROR(-32000, "unreadable"), id="protocol"),
    pytest.param(ValueError("unreadable"), id="value"),
    pytest.param(RuntimeError("unreadable"), id="runtime"),
    pytest.param(McpUnavailableError(), id="unavailable"),
]


@asynccontextmanager
async def started(
    source: InMemoryCompletionSource, sleep: Sleep = asyncio.sleep
) -> AsyncGenerator[Completions]:
    completions = Completions(sleep=sleep)
    async with completions.running(source):
        yield completions


async def settle() -> None:
    for _ in range(SETTLE_STEPS):
        await asyncio.sleep(0)


async def next_task(stream: AsyncGenerator[Task]) -> Task | None:
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await anext(stream, None)


def stop_listener(source: InMemoryCompletionSource) -> None:
    source.subscriptions[0].end(RuntimeError("broken"))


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


class TestRunning:
    @pytest.mark.asyncio
    async def test_each_completion_is_fetched_and_logged_once_without_streams(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        async with started(source):
            _ = source.complete("a")
            await wait_for_logs(capfire, RESULT_LOG, 1)

        [log] = logs(capfire, RESULT_LOG)
        assert log.attributes is not None
        assert log.attributes["logfire.level_num"] == INFO
        assert log.attributes["logfire.msg"] == "task result a"
        assert source.get_calls == ["a"]
        assert logs(capfire, LISTENER_LOG) == []

    @pytest.mark.asyncio
    async def test_a_repeated_id_is_fetched_once(self, capfire: CaptureLogfire) -> None:
        source = InMemoryCompletionSource()
        async with started(source):
            _ = source.complete("a")
            source.publish("a")
            _ = source.complete("b")
            await wait_for_logs(capfire, RESULT_LOG, 2)

        assert source.get_calls == ["a", "b"]
        assert logged_task_ids(capfire, RESULT_LOG) == ["a", "b"]

    @pytest.mark.asyncio
    async def test_a_task_is_fetched_once_for_every_stream(self) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            first = await completions.open()
            second = await completions.open()
            expected = source.complete("a")

            received = [await next_task(first), await next_task(second)]

        assert received == [expected, expected]
        assert source.get_calls == ["a"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", FETCH_ERRORS)
    async def test_a_task_whose_fetch_fails_is_skipped(
        self, capfire: CaptureLogfire, error: Exception
    ) -> None:
        source = InMemoryCompletionSource()
        source.fail_fetch("bad", error)
        async with started(source) as completions:
            stream = await completions.open()
            source.publish("bad")
            good = source.complete("good")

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
    async def test_a_lost_subscription_is_resumed_from_its_cursor(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        async with started(source):
            source.subscriptions[0].end(ServerLostError("c1"))
            await source.wait_for_subscriptions(2)
            source.subscriptions[1].end(ServerLostError("c2"))
            await source.wait_for_subscriptions(3)
            _ = source.complete("b")
            await wait_for_logs(capfire, RESULT_LOG, 1)

        assert source.resumed_from == ["c1", "c2"]
        assert logged_task_ids(capfire, RESULT_LOG) == ["b"]
        assert logs(capfire, LISTENER_LOG) == []

    @pytest.mark.asyncio
    async def test_a_lost_subscription_is_resumed_again_while_the_server_is_away(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        source.resume_failures = 2
        sleeps: list[float] = []

        async def sleep(seconds: float) -> None:
            sleeps.append(seconds)

        async with started(source, sleep):
            source.subscriptions[0].end(ServerLostError("c1"))
            await source.wait_for_subscriptions(2)
            _ = source.complete("b")
            await wait_for_logs(capfire, RESULT_LOG, 1)

        assert source.resumed_from == ["c1", "c1", "c1"]
        assert sleeps == [RETRY_INTERVAL_SECONDS] * 2
        assert logged_task_ids(capfire, RESULT_LOG) == ["b"]
        assert logs(capfire, LISTENER_LOG) == []

    @pytest.mark.asyncio
    async def test_a_failure_with_a_connected_client_ends_the_listener(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            stream = await completions.open()
            stop_listener(source)
            await wait_for_logs(capfire, LISTENER_LOG, 1)

            received = await next_task(stream)
            with pytest.raises(CompletionsStoppedError):
                _ = await completions.open()

        assert received is None
        assert listener_failures(capfire) == [(ERROR, ["exception"])]

    @pytest.mark.asyncio
    async def test_a_clean_end_with_a_connected_client_ends_the_listener(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            source.subscriptions[0].end()
            await wait_for_logs(capfire, LISTENER_LOG, 1)

            with pytest.raises(CompletionsStoppedError):
                _ = await completions.open()

        assert listener_failures(capfire) == [(ERROR, [])]

    @pytest.mark.asyncio
    async def test_leaving_stops_the_listener_without_a_failure(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            pass

        with pytest.raises(CompletionsStoppedError):
            _ = await completions.open()
        assert logs(capfire, LISTENER_LOG) == []


class TestOpen:
    @pytest.mark.asyncio
    async def test_delivers_each_task_in_order(self) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            stream = await completions.open()
            first = source.complete("a")
            second = source.complete("b")

            received = [await next_task(stream), await next_task(stream)]

        assert received == [first, second]

    @pytest.mark.asyncio
    async def test_shows_only_what_completes_after_it_opened(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        gate = source.hold_fetch()
        async with started(source) as completions:
            _ = source.complete("before")
            stream = await completions.open()
            during = source.complete("during")
            gate.set()

            received = await next_task(stream)
            await wait_for_logs(capfire, RESULT_LOG, 2)

        assert received == during
        assert logged_task_ids(capfire, RESULT_LOG) == ["before", "during"]

    @pytest.mark.asyncio
    async def test_a_stream_that_leaves_does_not_cancel_the_others_result(
        self,
    ) -> None:
        source = InMemoryCompletionSource()
        gate = source.hold_fetch()
        async with started(source) as completions:
            leaving = await completions.open()
            staying = await completions.open()
            expected = source.complete("a")
            waiting = asyncio.create_task(anext(leaving))
            await settle()

            _ = waiting.cancel()
            await settle()
            gate.set()
            received = await next_task(staying)

        assert received == expected
        assert waiting.cancelled()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error", [None, ServerLostError(None)], ids=["clean", "server lost"]
    )
    async def test_ends_when_its_subscription_ends_and_leaves_the_others(
        self, error: Exception | None
    ) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            ending = await completions.open()
            staying = await completions.open()
            source.subscriptions[1].end(error)

            ended = await next_task(ending)
            expected = source.complete("a")
            received = await next_task(staying)

        assert ended is None
        assert received == expected
        assert source.subscriptions[1].closed

    @pytest.mark.asyncio
    async def test_propagates_a_failure_of_its_subscription(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            stream = await completions.open()
            source.subscriptions[1].end(RuntimeError("broken stream"))

            with pytest.raises(RuntimeError, match="broken stream"):
                _ = await next_task(stream)
            _ = source.complete("a")
            await wait_for_logs(capfire, RESULT_LOG, 1)

        assert logs(capfire, LISTENER_LOG) == []

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stops_while_it_waits_for_an_event(
        self,
    ) -> None:
        source = InMemoryCompletionSource()
        completions = Completions()
        async with completions.running(source):
            stream = await completions.open()
            waiting = asyncio.create_task(next_task(stream))
            await settle()

        assert await waiting is None

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stops_while_it_waits_for_a_fetch(
        self,
    ) -> None:
        source = InMemoryCompletionSource()
        _ = source.hold_fetch()
        completions = Completions()
        async with completions.running(source):
            stream = await completions.open()
            _ = source.complete("a")
            waiting = asyncio.create_task(next_task(stream))
            await settle()

        assert await waiting is None

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stopped_before_its_first_read(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            stream = await completions.open()
            stop_listener(source)
            await wait_for_logs(capfire, LISTENER_LOG, 1)

            assert await next_task(stream) is None

    @pytest.mark.asyncio
    async def test_raises_when_the_listener_stops_while_it_subscribes(
        self, capfire: CaptureLogfire
    ) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            gate = source.hold_subscribe()
            opening = asyncio.create_task(completions.open())
            await settle()
            stop_listener(source)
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
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            streams = [await completions.open() for _ in range(2)]
            waiting = [asyncio.create_task(next_task(stream)) for stream in streams]
            await settle()

            completions.close()

            assert [await task for task in waiting] == [None, None]

    @pytest.mark.asyncio
    async def test_a_stream_opened_after_closing_ends_at_once(self) -> None:
        source = InMemoryCompletionSource()
        async with started(source) as completions:
            completions.close()
            stream = await completions.open()
            _ = source.complete("a")

            received = await next_task(stream)

        assert received is None
