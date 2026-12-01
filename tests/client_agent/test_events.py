import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import Final, final, override

import pytest
from fastmcp import Client
from fastmcp.client.transports import ClientTransport, FastMCPTransport
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from fastmcp_events import EventOccurrence, EventSubscription
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp_types import CallToolRequestParams
from opentelemetry._logs import SeverityNumber

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.connection import open_events_connection
from mcp_harness.client_agent.listener import (
    CompletionResults,
    Following,
    completed_tasks,
    fetch_task,
    record_completions,
    subscribe_from_now,
)
from mcp_harness.contract import GET_TASK, TASK_COMPLETED, Task
from mcp_harness.mcp_server import create_server
from tests.client_agent.asgi import serving
from tests.client_agent.support import (
    CountGetTask,
    CreateTaskModel,
    create_and_complete,
    logged_task_ids,
    wait_for_logs,
)
from tests.conftest import (
    EVENT_TIMEOUT,
    connect,
    listen,
    tolerate_unclosed_push_stream,
)
from tests.server_agent.helpers import logs

pytestmark = pytest.mark.asyncio

RESULT_LOG: Final = "task result {task_id}"
# Long enough for an event that is already on its way to arrive.
FOLLOW_UP_WAIT: Final = 0.2


async def test_events_streams_a_task_completed_right_after_connecting(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            serving(app) as served,
            connect(server) as worker,
            served.events() as stream,
        ):
            assert stream.status == 200
            task = await create_and_complete(worker, "Some text.")
            event = await stream.next_event()
    assert stream.headers[b"content-type"].startswith(b"text/event-stream")
    assert set(event) == {"event", "id", "data"}
    assert event["event"] == "task.completed"
    assert event["id"] == task.task_id
    assert Task.model_validate_json(event["data"]) == task
    [log] = logs(capfire, "task result {task_id}")
    assert log.attributes is not None
    assert log.attributes["task_id"] == task.task_id
    assert log.attributes["logfire.msg"] == f"task result {task.task_id}"


async def test_events_delivers_a_completion_during_an_agent_run() -> None:
    server = create_server()
    delivered: list[tuple[str, str]] = []

    async def complete_elsewhere(_prompt: str) -> None:
        # Runs inside the POST's first model request.
        task = await create_and_complete(worker, "Elsewhere.")
        delivered.append((task.task_id, (await stream.next_event())["id"]))

    scripted = CreateTaskModel(before_tool_call=complete_elsewhere)
    app = create_app(lambda: connect(server), server, scripted.model, attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            serving(app) as served,
            connect(server) as worker,
            served.events() as stream,
        ):
            response = await served.post_task({"text": "Mine."})
    assert response.status_code == 201
    [(completed, streamed)] = delivered
    assert streamed == completed


def _hold_subscriptions(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Keep every subscription from opening its stream until the gate is set."""
    gate = asyncio.Event()

    async def held(
        subscription: EventSubscription, results: CompletionResults
    ) -> AsyncGenerator[Task]:
        _ = await gate.wait()
        async with aclosing(completed_tasks(subscription, results)) as tasks:
            async for task in tasks:
                yield task

    monkeypatch.setattr("mcp_harness.client_agent.tasks.completed_tasks", held)
    return gate


async def test_events_delivers_a_completion_that_precedes_the_open_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gate = _hold_subscriptions(monkeypatch)
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with serving(app) as served, connect(server) as worker:
            _ = await create_and_complete(worker, "Before connecting.")
            async with served.events() as stream:
                task = await create_and_complete(worker, "While connected.")
                gate.set()
                event = await stream.next_event()
    assert event["id"] == task.task_id


async def test_events_sends_each_completion_to_every_connected_client(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    fetches = CountGetTask()
    server.add_middleware(fetches)
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            serving(app) as served,
            connect(server) as worker,
            served.events() as first,
        ):
            async with served.events() as second:
                one = await create_and_complete(worker, "One.")
                received = [await first.next_event(), await second.next_event()]
            two = await create_and_complete(worker, "Two.")
            remaining = await first.next_event()
    assert [event["id"] for event in received] == [one.task_id, one.task_id]
    assert remaining["id"] == two.task_id
    assert logged_task_ids(capfire, RESULT_LOG) == [one.task_id, two.task_id]
    assert fetches.calls == 2


async def test_each_completion_is_fetched_and_logged_once_without_subscribers(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    fetches = CountGetTask()
    server.add_middleware(fetches)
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


def _gate_fetches(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Keep every completed task from being fetched until the gate is set."""
    gate = asyncio.Event()

    async def gated[TransportT: ClientTransport](
        client: Client[TransportT], task_id: str
    ) -> Task:
        _ = await gate.wait()
        return await fetch_task(client, task_id)

    monkeypatch.setattr("mcp_harness.client_agent.listener.fetch_task", gated)
    return gate


async def test_events_skips_a_completion_fetched_after_connecting_but_finished_before(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = _gate_fetches(monkeypatch)
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with serving(app) as served, connect(server) as worker:
            before = await create_and_complete(worker, "Before connecting.")
            async with served.events() as stream:
                during = await create_and_complete(worker, "While connected.")
                gate.set()
                event = await stream.next_event()
                await wait_for_logs(capfire, RESULT_LOG, 2)
                with pytest.raises(TimeoutError):
                    async with asyncio.timeout(FOLLOW_UP_WAIT):
                        _ = await stream.next_event()
    assert event["id"] == during.task_id
    assert logged_task_ids(capfire, RESULT_LOG) == [before.task_id, during.task_id]


async def test_events_disconnecting_during_a_fetch_keeps_the_task_for_other_streams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gate = _gate_fetches(monkeypatch)
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            serving(app) as served,
            connect(server) as worker,
            served.events() as remaining,
        ):
            async with served.events():
                task = await create_and_complete(worker, "Some text.")
                # Both streams receive the event and wait for the fetch.
                await asyncio.sleep(FOLLOW_UP_WAIT)
            gate.set()
            event = await remaining.next_event()
    assert event["id"] == task.task_id


def _fail_first_fetch(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    """Raise `error` instead of fetching the first completed task."""
    failed: list[str] = []

    async def failing[TransportT: ClientTransport](
        client: Client[TransportT], task_id: str
    ) -> Task:
        if not failed:
            failed.append(task_id)
            raise error
        return await fetch_task(client, task_id)

    monkeypatch.setattr("mcp_harness.client_agent.listener.fetch_task", failing)


@pytest.mark.parametrize(
    "error",
    [
        ToolError("Unknown task_id"),
        ValueError("unreadable task"),
        MCPError(code=-32603, message="Internal error"),
    ],
    ids=["tool-error", "value-error", "mcp-error"],
)
async def test_events_skips_a_task_whose_fetch_fails(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    _fail_first_fetch(monkeypatch, error)
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            serving(app) as served,
            connect(server) as worker,
            served.events() as stream,
        ):
            failed = await create_and_complete(worker, "Fails.")
            fetched = await create_and_complete(worker, "Succeeds.")
            event = await stream.next_event()
            async with served.events() as later:
                assert later.status == 200
    assert event["id"] == fetched.task_id
    [log] = logs(capfire, "task result failed {task_id}")
    assert log.attributes is not None
    assert log.attributes["task_id"] == failed.task_id
    assert log.attributes["logfire.level_num"] == SeverityNumber.ERROR.value
    assert [event.name for event in log.events] == ["exception"]
    assert logged_task_ids(capfire, RESULT_LOG) == [fetched.task_id]
    assert logs(capfire, "completion listener failed") == []


def _end_stream(
    monkeypatch: pytest.MonkeyPatch, module: str, error: Exception | None = None
) -> asyncio.Event:
    """Replace the subscriptions `module` takes with streams that only end.

    Each ends once the gate is set, raising `error` if given. `api` takes the
    listener's subscription, `tasks` the one of each event stream.
    """
    gate = asyncio.Event()

    class LostStream:
        cursor: str | None = None

        async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
            _ = await gate.wait()
            if error is not None:
                raise error
            nothing: list[EventOccurrence] = []
            for occurrence in nothing:
                yield occurrence

    async def subscribe(_client: object) -> LostStream:
        return LostStream()

    monkeypatch.setattr(
        f"mcp_harness.client_agent.{module}.subscribe_from_now", subscribe
    )
    return gate


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("stream lost"),
        MCPError(code=-32000, message="Connection closed"),
        None,
    ],
    ids=["runtime-error", "mcp-error", "stream-ends"],
)
async def test_events_end_and_refuse_when_the_listener_stops(
    capfire: CaptureLogfire,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception | None,
) -> None:
    gate = _end_stream(monkeypatch, "api", error)
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with serving(app) as served:
            async with served.events() as stream:
                gate.set()
                assert await stream.rest() == ""
            async with asyncio.timeout(EVENT_TIMEOUT):
                refused = await served.http.get("/events")
            posted = await served.post_task({"text": "Some text."})
    assert refused.status_code == 503
    assert refused.content == b'{"detail":"Completion listener stopped"}'
    assert posted.status_code == 201
    [log] = logs(capfire, "completion listener failed")
    assert log.attributes is not None
    assert log.attributes["logfire.level_num"] == SeverityNumber.ERROR.value
    recorded: list[str] = [] if error is None else ["exception"]
    assert [event.name for event in log.events or []] == recorded


async def test_events_connected_just_before_the_listener_stops_end(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    held = _hold_subscriptions(monkeypatch)
    lost = _end_stream(monkeypatch, "api")
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with serving(app) as served, served.events() as stream:
            lost.set()
            await wait_for_logs(capfire, "completion listener failed", 1)
            held.set()
            assert await stream.rest() == ""


async def test_events_end_when_their_own_subscription_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ended = _end_stream(monkeypatch, "tasks")
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with serving(app) as served, served.events() as stream:
            ended.set()
            assert await stream.rest() == ""


async def test_events_waiting_for_a_fetch_end_when_the_listener_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The listener's stream is lost before it delivers the completion.
    lost = _end_stream(monkeypatch, "api")
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            connect(server) as worker,
            serving(app) as served,
            served.events() as stream,
        ):
            _ = await create_and_complete(worker, "Unrecorded.")
            # The event stream gets the event and waits for the listener.
            await asyncio.sleep(FOLLOW_UP_WAIT)
            lost.set()
            assert await stream.rest() == ""


@final
class _InvalidFirstResult(Middleware):
    """Answer the first get_task with content that breaks the tool's schema."""

    def __init__(self) -> None:
        self.answered = False

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name != GET_TASK or self.answered:
            return await call_next(context)
        self.answered = True
        content: dict[str, object] = {"unexpected": True}
        return ToolResult(structured_content=content)


async def test_events_skips_a_task_whose_result_breaks_the_tool_schema(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    server.add_middleware(_InvalidFirstResult())
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with (
            connect(server) as worker,
            serving(app) as served,
            served.events() as stream,
        ):
            failed = await create_and_complete(worker, "Invalid.")
            fetched = await create_and_complete(worker, "Valid.")
            event = await stream.next_event()
    assert event["id"] == fetched.task_id
    assert logged_task_ids(capfire, "task result failed {task_id}") == [failed.task_id]
    assert logged_task_ids(capfire, RESULT_LOG) == [fetched.task_id]
    assert logs(capfire, "completion listener failed") == []


async def test_events_are_refused_when_the_listener_stops_while_they_subscribe(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    lost = _end_stream(monkeypatch, "api")

    async def subscribe_as_the_listener_stops[TransportT: ClientTransport](
        client: Client[TransportT],
    ) -> EventSubscription:
        lost.set()
        await wait_for_logs(capfire, "completion listener failed", 1)
        return await subscribe_from_now(client)

    monkeypatch.setattr(
        "mcp_harness.client_agent.tasks.subscribe_from_now",
        subscribe_as_the_listener_stops,
    )
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with serving(app) as served, served.events() as stream:
            body = await stream.rest()
    assert stream.status == 503
    assert body == '{"detail":"Completion listener stopped"}'


async def test_events_stream_fails_when_its_subscription_fails_on_a_live_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failing = _end_stream(monkeypatch, "tasks", RuntimeError("broken subscription"))
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)

    async def follow() -> None:
        async with served.events() as stream:
            failing.set()
            _ = await stream.rest()

    with tolerate_unclosed_push_stream():
        async with serving(app) as served:
            with pytest.raises(ExceptionGroup) as raised:
                await follow()
    assert raised.group_contains(RuntimeError, match="broken subscription", depth=None)


async def test_events_end_when_their_subscription_fails_with_its_client_gone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The listener's stream stays open, so only the stream's own failure ends it.
    _ = _end_stream(monkeypatch, "api")

    @final
    class DyingStream:
        cursor: str | None = None

        def __init__(self, client: Client[FastMCPTransport]) -> None:
            self._client = client

        async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
            monkeypatch.setattr(self._client, "is_connected", lambda: False)
            nothing: list[EventOccurrence] = []
            for occurrence in nothing:
                yield occurrence
            msg = "session closed"
            raise RuntimeError(msg)

    async def subscribe(client: Client[FastMCPTransport]) -> DyingStream:
        return DyingStream(client)

    monkeypatch.setattr("mcp_harness.client_agent.tasks.subscribe_from_now", subscribe)
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with tolerate_unclosed_push_stream():
        async with serving(app) as served, served.events() as stream:
            assert await stream.rest() == ""


@final
class _Replay:
    """A stream of already received occurrences."""

    cursor: str | None = None

    def __init__(self, occurrences: list[EventOccurrence]) -> None:
        self._occurrences = occurrences
        self.ended = asyncio.Event()

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in self._occurrences:
            yield occurrence
        self.ended.set()


async def test_a_replayed_completion_is_fetched_and_logged_once(
    capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = create_server()
    fetches = CountGetTask()
    server.add_middleware(fetches)
    with tolerate_unclosed_push_stream():
        async with connect(server) as worker:
            received = await listen(worker, TASK_COMPLETED)
            task = await create_and_complete(worker, "Some text.")
            [occurrence] = await received
        replayed = _Replay([occurrence, occurrence])

        async def subscribe(_client: object) -> _Replay:
            return replayed

        monkeypatch.setattr(
            "mcp_harness.client_agent.api.subscribe_from_now", subscribe
        )
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        async with serving(app):
            # The replay is all there is, so the stream ends after both.
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await replayed.ended.wait()
    assert logged_task_ids(capfire, RESULT_LOG) == [task.task_id]
    assert fetches.calls == 1


@final
class _FailingStream:
    """A stream that fails as soon as it is read."""

    cursor: str | None = None

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        nothing: list[EventOccurrence] = []
        for occurrence in nothing:
            yield occurrence
        msg = "stream lost"
        raise RuntimeError(msg)


async def test_the_listener_raises_what_its_stream_fails_with() -> None:
    server = create_server()
    async with (
        connect(server) as client,
        open_events_connection(lambda: connect(server), attempts=1) as events,
    ):
        following = Following(client, _FailingStream())
        with pytest.raises(RuntimeError, match="stream lost"):
            await record_completions(events, following, CompletionResults())
