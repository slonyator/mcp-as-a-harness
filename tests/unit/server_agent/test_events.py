"""The listener against in-memory servers with a push subscription."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial

import pytest
from fastmcp.client.transports import FastMCPTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension, EventSubscription
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue
from pydantic_ai.messages import ModelMessage, ModelResponse
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    TASK_COMPLETED,
    Session,
    Task,
    UnavailableError,
    connection,
    create_task_arguments,
    get_task_arguments,
    subscribe,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent.events import Listener
from mcp_harness.server_agent.tasks import Agent
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    listen,
    tolerate_unclosed_push_stream,
)
from tests.spans import logs
from tests.support.client import WARN, logged_task_ids, wait_for_logs
from tests.support.hand_backs import Fault, faulty_app
from tests.support.http_server import RestartableMcpServer
from tests.support.server_agent import (
    RESULT,
    RecordingModel,
    connect_agent,
)
from tests.support.streams import Ending, Failing, Gated, Rejecting, Tracked
from tests.support.tasks import start_task

SUBSCRIBED = "subscribed to {event_type}"


def attribute(span: ReadableSpan, key: str) -> AttributeValue | None:
    assert span.attributes is not None
    return span.attributes.get(key)


async def fetch_task(client: InMemoryClient, task_id: str) -> Task:
    return task_from_result(
        await client.call_tool(GET_TASK, get_task_arguments(task_id))
    )


async def create_task(client: InMemoryClient, description: str) -> str:
    created = await client.call_tool(CREATE_TASK, create_task_arguments(description))
    return task_from_result(created).task_id


async def completed_after(client: InMemoryClient, *descriptions: str) -> list[str]:
    """Create tasks in order and wait until each has been completed."""
    completed = await listen(client, TASK_COMPLETED, count=len(descriptions))
    ids = [await create_task(client, description) for description in descriptions]
    occurrences = await asyncio.wait_for(completed, EVENT_TIMEOUT)
    assert [occurrence.event_id for occurrence in occurrences] == ids
    return ids


@asynccontextmanager
async def running(
    capfire: CaptureLogfire, model: RecordingModel
) -> AsyncGenerator[InMemoryClient]:
    """Run a listener once it is subscribed; stop it afterwards."""
    server = create_server()
    session = Session(partial(connect_agent, server), attempts=1)
    with tolerate_unclosed_push_stream():
        async with session, connect_agent(server) as client:
            listener = Listener(session, model.agent())
            task = asyncio.create_task(listener.run())
            await wait_for_logs(capfire, SUBSCRIBED, 1)
            yield client
            _ = task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task


class TestRun:
    @pytest.mark.asyncio
    async def test_live_events_are_processed_in_order(
        self, capfire: CaptureLogfire
    ) -> None:
        model = RecordingModel()
        async with running(capfire, model) as client:
            ids = await completed_after(client, "One.", "Two.")
            tasks = [await fetch_task(client, task_id) for task_id in ids]
        assert model.prompts == ["One.", "Two."]
        assert [task.status for task in tasks] == ["completed", "completed"]
        assert tasks[0].result == RESULT
        runs = logs(capfire, "agent run {task_id}")
        received = logs(capfire, "event received {event_type} {task_id}")
        assert [attribute(span, "task_id") for span in runs] == ids
        assert [attribute(span, "event_type") for span in received] == [
            "task.created"
        ] * 2
        first_end = runs[0].end_time
        second_start = received[1].start_time
        assert first_end is not None
        assert second_start is not None
        assert first_end <= second_start

    @pytest.mark.asyncio
    async def test_failed_run_is_logged_and_listening_continues(
        self, capfire: CaptureLogfire
    ) -> None:
        model = RecordingModel(fail_on="Will fail.")
        async with running(capfire, model) as client:
            completed = await listen(client, TASK_COMPLETED)
            failing = await create_task(client, "Will fail.")
            passing = await create_task(client, "Fine.")
            [done] = await asyncio.wait_for(completed, EVENT_TIMEOUT)
            first = await fetch_task(client, failing)
            second = await fetch_task(client, passing)
        assert done.event_id == passing
        assert first.status == "pending"
        assert first.result is None
        assert second.result == RESULT
        [failed] = logs(capfire, "task failed {task_id}")
        assert attribute(failed, "task_id") == failing
        assert attribute(failed, "logfire.level_num") == 17
        assert [event.name for event in failed.events] == ["exception"]

    @pytest.mark.asyncio
    async def test_the_active_subscription_is_announced(
        self, capfire: CaptureLogfire
    ) -> None:
        async with running(capfire, RecordingModel()):
            subscribed = logs(capfire, SUBSCRIBED)
        [log] = subscribed
        assert attribute(log, "logfire.msg") == "subscribed to task.created"
        assert attribute(log, "event_type") == "task.created"
        assert attribute(log, "task_id") is None

    @pytest.mark.asyncio
    async def test_the_announcement_waits_for_the_server_to_activate_the_stream(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gated: list[Gated[FastMCPTransport]] = []
        created = asyncio.Event()

        def hold(
            client: InMemoryClient, event_type: str, *, cursor: str | None
        ) -> Gated[FastMCPTransport]:
            gated.append(Gated(client, event_type, cursor=cursor))
            created.set()
            return gated[0]

        monkeypatch.setattr(connection, "subscribe", hold)
        server = create_server()
        with tolerate_unclosed_push_stream():
            async with Session(partial(connect_agent, server), attempts=1) as session:
                listener = Listener(session, RecordingModel().agent())
                task = asyncio.create_task(listener.run())
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await created.wait()
                    _ = await gated[0].started.wait()
                await asyncio.sleep(0)
                before = len(logs(capfire, SUBSCRIBED))
                gated[0].gate.set()
                await wait_for_logs(capfire, SUBSCRIBED, 1)
                _ = task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        assert before == 0
        assert len(logs(capfire, SUBSCRIBED)) == 1

    @pytest.mark.asyncio
    async def test_a_rejected_stream_is_never_announced_and_ends_the_listener(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(connection, "subscribe", Rejecting)
        server = create_server()
        async with Session(partial(connect_agent, server), attempts=1) as session:
            listener = Listener(session, RecordingModel().agent())
            with pytest.raises(
                connection.PROTOCOL_ERROR, match="events/stream rejected"
            ):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await listener.run()
        assert logs(capfire, SUBSCRIBED) == []

    @pytest.mark.asyncio
    async def test_a_cancelled_listener_has_released_its_stream_when_it_exits(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        tracked: list[Tracked[FastMCPTransport]] = []
        processing = asyncio.Event()

        def track(
            client: InMemoryClient, event_type: str, *, cursor: str | None
        ) -> Tracked[FastMCPTransport]:
            tracked.append(Tracked(client, event_type, cursor=cursor))
            return tracked[-1]

        async def hang(
            _messages: list[ModelMessage], _info: AgentInfo
        ) -> ModelResponse:
            processing.set()
            _ = await asyncio.Event().wait()
            raise AssertionError

        monkeypatch.setattr(connection, "subscribe", track)
        server = create_server()
        with tolerate_unclosed_push_stream():
            async with (
                Session(partial(connect_agent, server), attempts=1) as session,
                connect_agent(server) as client,
            ):
                listener = Listener(session, Agent(FunctionModel(hang)))
                task = asyncio.create_task(listener.run())
                await wait_for_logs(capfire, SUBSCRIBED, 1)
                _ = await create_task(client, "Held.")
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await processing.wait()
                _ = task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                released = tracked[0].released
        assert released

    @pytest.mark.parametrize("stream", [Ending, Failing])
    @pytest.mark.asyncio
    async def test_dropped_stream_resumes_from_the_cursor(
        self,
        capfire: CaptureLogfire,
        monkeypatch: pytest.MonkeyPatch,
        stream: type[Ending[FastMCPTransport]],
    ) -> None:
        dropped: list[Ending[FastMCPTransport]] = []

        def drop_first(
            client: InMemoryClient, event_type: str, *, cursor: str | None
        ) -> EventSubscription | Ending[FastMCPTransport]:
            if dropped:
                return subscribe(client, event_type, cursor=cursor)
            dropped.append(stream(client, event_type, cursor=cursor))
            return dropped[0]

        model = RecordingModel()
        monkeypatch.setattr(connection, "subscribe", drop_first)
        monkeypatch.setattr(connection, "RETRY_INTERVAL_SECONDS", 0)
        async with running(capfire, model) as client:
            [done] = await completed_after(client, "After.")
        [resubscribed] = logs(capfire, "resubscribing to {event_type} from {cursor}")
        assert model.prompts == ["After."]
        assert done
        assert attribute(resubscribed, "cursor") == dropped[0].cursor
        expected_failures = 1 if stream is Failing else 0
        assert (
            len(logs(capfire, "event stream failed {event_type}")) == expected_failures
        )

    @pytest.mark.asyncio
    async def test_raises_when_the_server_is_gone_for_good(
        self, capfire: CaptureLogfire
    ) -> None:
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                extensions = [EventsClientExtension(), SkillsClientExtension()]
                connect = partial(Session.http, mcp.url, *extensions)
                async with Session(connect, attempts=1) as session:
                    listener = Listener(session, RecordingModel().agent())
                    running_listener = asyncio.create_task(listener.run())
                    await wait_for_logs(capfire, SUBSCRIBED, 1)
                    await mcp.stop()
                    with pytest.raises(UnavailableError):
                        await asyncio.wait_for(running_listener, EVENT_TIMEOUT)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fault", ["refused", *Fault], ids=str)
    @pytest.mark.filterwarnings(
        "ignore:Unclosed <MemoryObjectSendStream:ResourceWarning"
    )
    async def test_a_failed_hand_back_is_a_warning_and_the_run_is_not_repeated(
        self,
        capfire: CaptureLogfire,
        monkeypatch: pytest.MonkeyPatch,
        fault: Fault | str,
    ) -> None:
        monkeypatch.setattr(connection, "RETRY_INTERVAL_SECONDS", RETRY_SECONDS)
        model = RecordingModel()
        with tolerate_unclosed_push_stream():
            async with RestartableMcpServer() as mcp:
                if isinstance(fault, Fault):
                    await mcp.stop()
                    await mcp.start(faulty_app(fault))
                agent = Agent(
                    FunctionModel(
                        stop_on_first_prompt(mcp, model, stop=fault == "refused")
                    ),
                    hand_back_seconds=HAND_BACK_SECONDS,
                )
                async with event_agent(mcp, agent):
                    await wait_for_logs(capfire, SUBSCRIBED, 1)
                    first = await started(mcp, "First.")
                    await wait_for_logs(capfire, "hand-back failed {task_id}", 1)
                    if fault == "refused":
                        await mcp.start()
                        await wait_for_pending(capfire, "events/stream", 2)
                    second = await started(mcp, "Second.")
                    await wait_for_completed(capfire, second)
        assert model.prompts.count("First.") == 1
        [failed] = logs(capfire, "hand-back failed {task_id}")
        assert attribute(failed, "task_id") == first
        assert attribute(failed, "logfire.level_num") == WARN
        assert list(failed.events) == []
        assert logs(capfire, "task failed {task_id}") == []
        assert second in logged_task_ids(
            capfire, "event received {event_type} {task_id}"
        )


RETRY_SECONDS = 0.05
HAND_BACK_SECONDS = 0.2


def stop_on_first_prompt(
    mcp: RestartableMcpServer, model: RecordingModel, *, stop: bool
) -> Callable[[list[ModelMessage], AgentInfo], Awaitable[ModelResponse]]:
    """Answer as `model`; with `stop`, stop the server before the first answer."""
    stopping = [stop]

    async def answer(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if stopping.pop() if stopping else False:
            await mcp.stop()
        return model(messages, info)

    return answer


@asynccontextmanager
async def event_agent(mcp: RestartableMcpServer, agent: Agent) -> AsyncGenerator[None]:
    """Run the event agent against `mcp` as its entry point wires it."""
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    session = Session(partial(Session.http, mcp.url, *extensions), attempts=100)

    async def listen() -> None:
        async with session:
            await Listener(session, agent).run()

    running_listener = asyncio.create_task(listen())
    try:
        yield
    finally:
        _ = running_listener.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running_listener


async def started(mcp: RestartableMcpServer, description: str) -> str:
    """Start an MCP Task through a client of its own and return its id."""
    async with Session.http(mcp.url) as client:
        return (await start_task(client, description)).task_id


async def wait_for_completed(capfire: CaptureLogfire, task_id: str) -> None:
    for _ in range(int(EVENT_TIMEOUT / RETRY_SECONDS)):
        if task_id in logged_task_ids(capfire, "task completed {task_id}"):
            return
        await asyncio.sleep(RETRY_SECONDS)
    msg = f"task {task_id} was never completed"
    raise AssertionError(msg)


async def wait_for_pending(capfire: CaptureLogfire, name: str, count: int) -> None:
    for _ in range(int(EVENT_TIMEOUT / RETRY_SECONDS)):
        pending = [
            span
            for span in capfire.exporter.exported_spans
            if span.name == name
            and attribute(span, "logfire.span_type") == "pending_span"
        ]
        if len(pending) >= count:
            return
        await asyncio.sleep(RETRY_SECONDS)
    msg = f"fewer than {count} {name!r} spans were started"
    raise AssertionError(msg)
