import asyncio
from collections.abc import AsyncGenerator
from typing import Final, final

import pytest
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.connection import open_events_connection
from mcp_harness.client_agent.listener import (
    CompletionResults,
    Following,
    ListenerStoppedError,
    completed_tasks,
    fetch_task,
    fetch_through,
    record_completions,
    start_listener,
    subscribe_from_now,
)
from mcp_harness.contract import (
    CREATE_TASK,
    TASK_COMPLETED,
    Task,
    create_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    collect,
    connect,
    listen,
    tolerate_unclosed_push_stream,
)
from tests.spans import logs
from tests.unit.client_agent.asgi import serving
from tests.unit.client_agent.support import (
    completed_occurrences,
    counted_server,
    create_and_complete,
    logged_task_ids,
    wait_for_logs,
)

RESULT_LOG: Final = "task result {task_id}"


PENDING = Task(task_id="t", description="d", status="pending")


async def never() -> int:
    _ = await asyncio.Event().wait()
    return 0


@final
class Failing:
    """A stream of occurrences that then fails."""

    cursor: str | None = None

    def __init__(self, occurrences: list[EventOccurrence], error: Exception) -> None:
        self.occurrences = occurrences
        self.error = error

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in self.occurrences:
            yield occurrence
        raise self.error


async def create_pending(client: InMemoryClient, description: str) -> Task:
    return task_from_result(
        await client.call_tool(CREATE_TASK, create_task_arguments(description))
    )


@final
class Silent:
    """A stream that never delivers an occurrence."""

    cursor: str | None = None

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        _ = await asyncio.Event().wait()
        for occurrence in await completed_occurrences([]):
            yield occurrence


@final
class Replay:
    """A stream of already received occurrences."""

    cursor: str | None = None

    def __init__(self, occurrences: list[EventOccurrence]) -> None:
        self._occurrences = occurrences
        self.ended = asyncio.Event()

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in self._occurrences:
            yield occurrence
        self.ended.set()


class TestStartListener:
    @pytest.mark.asyncio
    async def test_stops_the_results_and_logs_a_failure_when_the_listener_fails(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        results = CompletionResults()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            following = Following(worker, Failing([], RuntimeError("broken")))
            listener = start_listener(events, following, results)
            with pytest.raises(RuntimeError, match="broken"):
                await listener

        assert results.is_stopped
        [failure] = logs(capfire, "completion listener failed")
        assert [event.name for event in failure.events] == ["exception"]

    @pytest.mark.asyncio
    async def test_cancelling_the_listener_stops_the_results_without_a_failure(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        results = CompletionResults()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            listener = start_listener(events, Following(worker, Silent()), results)
            await asyncio.sleep(0)
            _ = listener.cancel()
            with pytest.raises(asyncio.CancelledError):
                await listener

        assert results.is_stopped
        assert logs(capfire, "completion listener failed") == []

    @pytest.mark.asyncio
    async def test_each_completion_is_fetched_and_logged_once_without_subscribers(
        self, capfire: CaptureLogfire
    ) -> None:
        server, fetches = counted_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with serving(app), connect(server) as worker:
                task = await create_and_complete(worker, "Some text.")
                await wait_for_logs(capfire, RESULT_LOG, 1)
        [log] = logs(capfire, RESULT_LOG)
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert log.attributes["logfire.msg"] == f"task result {task.task_id}"
        assert fetches.calls == 1
        assert logs(capfire, "completion listener failed") == []

    @pytest.mark.asyncio
    async def test_a_replayed_completion_is_fetched_and_logged_once(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        server, fetches = counted_server()
        with tolerate_unclosed_push_stream():
            async with connect(server) as worker:
                received = await listen(worker, TASK_COMPLETED)
                task = await create_and_complete(worker, "Some text.")
                [occurrence] = await received
            replayed = Replay([occurrence, occurrence])

            async def subscribe(_client: Client[ClientTransport]) -> Replay:
                return replayed

            monkeypatch.setattr(
                "mcp_harness.client_agent.api.subscribe_from_now", subscribe
            )
            app = create_app(lambda: connect(server), server, "test", attempts=1)
            async with serving(app):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await replayed.ended.wait()
        assert logged_task_ids(capfire, RESULT_LOG) == [task.task_id]
        assert fetches.calls == 1


class TestFetchTask:
    @pytest.mark.asyncio
    async def test_returns_the_task_stored_on_the_server(self) -> None:
        async with connect(create_server()) as client:
            created = await create_pending(client, "Some text.")
            fetched = await fetch_task(client, created.task_id)

        assert fetched == created

    @pytest.mark.asyncio
    async def test_raises_the_servers_answer_for_an_unknown_task(self) -> None:
        async with connect(create_server()) as client:
            with pytest.raises(ToolError, match="Unknown task_id: nope"):
                _ = await fetch_task(client, "nope")


class TestSubscribeFromNow:
    @pytest.mark.asyncio
    async def test_delivers_only_completions_after_the_call(self) -> None:
        async with connect(create_server()) as worker:
            _ = await create_and_complete(worker, "Before.")
            subscription = await subscribe_from_now(worker)
            after = await create_and_complete(worker, "After.")
            with tolerate_unclosed_push_stream():
                occurrences = await asyncio.wait_for(
                    collect(subscription, 1), EVENT_TIMEOUT
                )

        assert [occurrence.event_id for occurrence in occurrences] == [after.task_id]


class TestFetchThrough:
    @pytest.mark.asyncio
    async def test_returns_the_task_through_the_connection(self) -> None:
        server = create_server()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            created = await create_pending(worker, "Some text.")
            fetched = await fetch_through(events, created.task_id)

        assert fetched == created


class TestIsStopped:
    def test_is_false_until_the_listener_stops(self) -> None:
        results = CompletionResults()
        before = results.is_stopped

        results.stop()

        assert (before, results.is_stopped) == (False, True)


class TestStop:
    @pytest.mark.asyncio
    async def test_ends_a_wait_in_progress(self) -> None:
        results = CompletionResults()
        waiting = asyncio.create_task(results.unless_stopped(never()))
        await asyncio.sleep(0)

        results.stop()

        with pytest.raises(ListenerStoppedError):
            async with asyncio.timeout(EVENT_TIMEOUT):
                await waiting

    @pytest.mark.asyncio
    async def test_ends_a_wait_for_a_result(self) -> None:
        results = CompletionResults()
        waiting = asyncio.create_task(results.get("t"))
        await asyncio.sleep(0)

        results.stop()

        with pytest.raises(ListenerStoppedError):
            async with asyncio.timeout(EVENT_TIMEOUT):
                await waiting


class TestUnlessStopped:
    @pytest.mark.asyncio
    async def test_returns_the_awaited_value_while_running(self) -> None:
        async def answer() -> int:
            await asyncio.sleep(0)
            return 42

        assert await CompletionResults().unless_stopped(answer()) == 42

    @pytest.mark.asyncio
    async def test_raises_at_once_when_the_listener_already_stopped(self) -> None:
        results = CompletionResults()
        results.stop()

        waiting = asyncio.create_task(results.unless_stopped(never()))

        with pytest.raises(ListenerStoppedError):
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await waiting


class TestIsResolved:
    @pytest.mark.asyncio
    async def test_is_true_only_for_a_task_the_listener_handled(self) -> None:
        results = CompletionResults()
        unknown = results.is_resolved("t")

        results.resolve("t", PENDING)

        assert (unknown, results.is_resolved("t"), results.is_resolved("u")) == (
            False,
            True,
            False,
        )

    @pytest.mark.asyncio
    async def test_is_false_for_a_task_somebody_waits_on(self) -> None:
        results = CompletionResults()
        waiting = asyncio.create_task(results.get("t"))
        await asyncio.sleep(0)

        assert not results.is_resolved("t")
        results.resolve("t", None)
        assert await waiting is None


class TestResolve:
    @pytest.mark.asyncio
    async def test_hands_the_task_to_every_waiting_caller(self) -> None:
        results = CompletionResults()
        waiting = [asyncio.create_task(results.get("t")) for _ in range(2)]
        await asyncio.sleep(0)

        results.resolve("t", PENDING)

        assert await asyncio.gather(*waiting) == [PENDING, PENDING]

    @pytest.mark.asyncio
    async def test_keeps_a_task_whose_fetch_failed_as_none(self) -> None:
        results = CompletionResults()

        results.resolve("t", None)

        assert await results.get("t") is None


class TestGet:
    @pytest.mark.asyncio
    async def test_returns_a_result_resolved_before_asking(self) -> None:
        results = CompletionResults()
        results.resolve("t", PENDING)

        assert await results.get("t") == PENDING

    @pytest.mark.asyncio
    async def test_waits_for_the_listener_to_resolve_the_task(self) -> None:
        results = CompletionResults()
        waiting = asyncio.create_task(results.get("t"))
        await asyncio.sleep(0)
        assert not waiting.done()

        results.resolve("t", PENDING)

        assert await waiting == PENDING

    @pytest.mark.asyncio
    async def test_a_caller_that_gives_up_does_not_cancel_the_others_result(
        self,
    ) -> None:
        results = CompletionResults()
        leaving = asyncio.create_task(results.get("t"))
        staying = asyncio.create_task(results.get("t"))
        await asyncio.sleep(0)

        _ = leaving.cancel()
        results.resolve("t", PENDING)

        assert await staying == PENDING
        assert leaving.cancelled()

    @pytest.mark.asyncio
    async def test_raises_when_the_listener_stops_first(self) -> None:
        results = CompletionResults()
        results.stop()

        with pytest.raises(ListenerStoppedError):
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await results.get("t")


class TestRecordCompletions:
    @pytest.mark.asyncio
    async def test_fetches_and_resolves_the_task_behind_every_event(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        results = CompletionResults()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            first = await create_pending(worker, "One.")
            second = await create_pending(worker, "Two.")
            occurrences = await completed_occurrences([first.task_id, second.task_id])

            await record_completions(
                events, Following(worker, Replay(occurrences)), results
            )

        assert [await results.get(t.task_id) for t in (first, second)] == [
            first,
            second,
        ]
        assert logged_task_ids(capfire, RESULT_LOG) == [first.task_id, second.task_id]

    @pytest.mark.asyncio
    async def test_records_a_task_that_cannot_be_fetched_as_none(
        self, capfire: CaptureLogfire
    ) -> None:
        results = CompletionResults()
        [occurrence] = await completed_occurrences(["unknown"])
        server = create_server()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            await record_completions(
                events, Following(worker, Replay([occurrence])), results
            )

        assert await results.get("unknown") is None
        assert logged_task_ids(capfire, "task result failed {task_id}") == ["unknown"]

    @pytest.mark.asyncio
    async def test_fetches_a_repeated_event_once(self) -> None:
        server, fetches = counted_server()
        results = CompletionResults()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            created = await create_pending(worker, "One.")
            [occurrence] = await completed_occurrences([created.task_id])

            await record_completions(
                events, Following(worker, Replay([occurrence, occurrence])), results
            )

        assert fetches.calls == 1

    @pytest.mark.asyncio
    async def test_raises_a_failure_of_the_stream_while_the_server_is_there(
        self,
    ) -> None:
        server = create_server()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            stream = Failing([], RuntimeError("broken stream"))

            with pytest.raises(RuntimeError, match="broken stream"):
                await record_completions(
                    events, Following(worker, stream), CompletionResults()
                )


class TestCompletedTasks:
    @pytest.mark.asyncio
    async def test_yields_the_listeners_task_for_every_event_in_order(self) -> None:
        results = CompletionResults()
        first = Task(task_id="a", description="One.", status="pending")
        second = Task(task_id="b", description="Two.", status="pending")
        results.resolve("a", first)
        results.resolve("b", second)
        occurrences = await completed_occurrences(["a", "b"])

        received = [
            task async for task in completed_tasks(Replay(occurrences), results)
        ]

        assert received == [first, second]

    @pytest.mark.asyncio
    async def test_skips_a_task_that_could_not_be_fetched(self) -> None:
        results = CompletionResults()
        fetched = Task(task_id="b", description="Two.", status="pending")
        results.resolve("a", None)
        results.resolve("b", fetched)
        occurrences = await completed_occurrences(["a", "b"])

        received = [
            task async for task in completed_tasks(Replay(occurrences), results)
        ]

        assert received == [fetched]

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stops_while_it_waits_for_an_event(
        self,
    ) -> None:
        results = CompletionResults()
        gate = asyncio.Event()

        class Waiting:
            cursor: str | None = None

            async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
                _ = await gate.wait()
                for occurrence in await completed_occurrences([]):
                    yield occurrence

        pending = asyncio.create_task(anext(completed_tasks(Waiting(), results), None))
        await asyncio.sleep(0)

        results.stop()

        async with asyncio.timeout(EVENT_TIMEOUT):
            assert await pending is None

    @pytest.mark.asyncio
    async def test_ends_when_the_listener_stops_while_it_waits_for_a_fetch(
        self,
    ) -> None:
        results = CompletionResults()
        occurrences = await completed_occurrences(["a"])
        pending = asyncio.create_task(
            anext(completed_tasks(Replay(occurrences), results), None)
        )
        await asyncio.sleep(0)

        results.stop()

        async with asyncio.timeout(EVENT_TIMEOUT):
            assert await pending is None
