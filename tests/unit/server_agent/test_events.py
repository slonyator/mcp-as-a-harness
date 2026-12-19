"""The listener against in-memory servers with a push subscription."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Sequence
from contextlib import asynccontextmanager, suppress
from functools import partial
from typing import Literal, Protocol, final, override

import pytest
from fastmcp.client.transports import FastMCPTransport
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp_events import EventSubscription
from fastmcp_tasks.client import ToolTask
from logfire.testing import CaptureLogfire
from mcp.types import INVALID_REQUEST
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue
from pydantic import BaseModel
from pydantic_ai.messages import ModelMessage, ModelResponse
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.contract import (
    TASK_CANCELLED,
    TASK_CREATED,
    Session,
    Subscription,
    Unconfirmed,
    connection,
)
from mcp_harness.mcp_server import Instance
from mcp_harness.server_agent.events import Listener
from mcp_harness.server_agent.tasks import Worker
from tests.conftest import (
    ACTIVATION_POLL_SECONDS,
    ACTIVATION_POLLS,
    EVENT_TIMEOUT,
    InMemoryClient,
    listen,
    tolerate_unclosed_push_stream,
)
from tests.spans import descends_from, logs
from tests.support import unreachable
from tests.support.client import wait_for_logs
from tests.support.hand_backs import HAND_BACK_TOOLS, HandBackRecorder
from tests.support.server_agent import (
    RESULT,
    SERVER,
    HeldModel,
    RecordingModel,
    connect_agent,
    selection,
)
from tests.support.server_agent import TASK_SKILL as SKILL
from tests.support.streams import (
    OPEN_SUBSCRIPTION,
    Ending,
    Failing,
    Interrupted,
    Rejecting,
    Relayed,
)
from tests.support.tasks import ended, outcome_of, start_task
from tests.support.unreachable import Unanswered

SUBSCRIBED = "subscribed to {event_type}"
STOPPED = "task stopped {task_id}"
REJECTED = "hand-back rejected {task_id}"
type Stream = (
    EventSubscription | Ending[FastMCPTransport] | Interrupted[FastMCPTransport]
)


class Opens(Protocol):
    def __call__(
        self, client: InMemoryClient, event_type: str, *, cursor: str | None
    ) -> Stream: ...


class NamedPoll(BaseModel):
    name: str


@final
class Polls(Middleware):
    """Record the event type of every `events/poll` request, in order."""

    def __init__(self) -> None:
        self.names: list[str] = []

    @override
    async def on_message[MessageT, ResultT](
        self,
        context: MiddlewareContext[MessageT],
        call_next: CallNext[MessageT, ResultT],
    ) -> ResultT:
        if context.method == "events/poll":
            self.names.append(NamedPoll.model_validate(context.message).name)
        return await call_next(context)


def only(chosen: str, make: type[Ending[FastMCPTransport]]) -> Opens:
    """Open `make` streams for the `chosen` event type and production ones else."""

    def opened(
        client: InMemoryClient, event_type: str, *, cursor: str | None
    ) -> Stream:
        if event_type == chosen:
            return make(client, event_type, cursor=cursor)
        return OPEN_SUBSCRIPTION(client, event_type, cursor=cursor)

    return opened


@final
class Relays:
    """The `Relayed` streams opened so far, by event type."""

    def __init__(self) -> None:
        self.opened: dict[str, list[Relayed[FastMCPTransport]]] = {}
        self.arrival = asyncio.Event()

    def add(self, stream: Relayed[FastMCPTransport]) -> None:
        self.opened.setdefault(stream.name, []).append(stream)
        self.arrival.set()

    async def nth(self, event_type: str, index: int = 0) -> Relayed[FastMCPTransport]:
        """The `index`-th stream opened for `event_type`, waiting until it is."""
        async with asyncio.timeout(EVENT_TIMEOUT):
            while len(self.opened.get(event_type, [])) <= index:
                self.arrival.clear()
                _ = await self.arrival.wait()
        return self.opened[event_type][index]


def relayed(
    monkeypatch: pytest.MonkeyPatch, *event_types: str, start: bool = True
) -> Relays:
    """Open a `Relayed` stream for each of `event_types`; return them as opened."""
    relays = Relays()

    def relay(
        client: InMemoryClient, event_type: str, *, cursor: str | None
    ) -> EventSubscription | Relayed[FastMCPTransport]:
        if event_type not in event_types:
            return OPEN_SUBSCRIPTION(client, event_type, cursor=cursor)
        stream = Relayed(client, event_type, cursor=cursor)
        if not start:
            stream.start.clear()
        relays.add(stream)
        return stream

    monkeypatch.setattr(Subscription, "open", relay)
    return relays


async def confirmed(stream: Relayed[FastMCPTransport]) -> None:
    """Wait until the server sent the stream's first cursor."""
    for _ in range(ACTIVATION_POLLS):
        if not isinstance(stream.cursor, Unconfirmed | None):
            return
        await asyncio.sleep(ACTIVATION_POLL_SECONDS)
    msg = f"{stream.name} was never confirmed"
    raise AssertionError(msg)


def cleaning_worker(entered: asyncio.Event, cleaning: asyncio.Event) -> Worker:
    """A worker whose run hangs, then lingers in its cancellation cleanup."""

    async def hang(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if selection(info, SKILL) is not None:
            return RecordingModel()(messages, info)
        entered.set()
        try:
            _ = await asyncio.Event().wait()
        except asyncio.CancelledError:
            cleaning.set()
            _ = await asyncio.Event().wait()
        raise AssertionError

    return Worker(FunctionModel(hang), server=SERVER)


async def settle(awaitable: Awaitable[bool | None]) -> None:
    async with asyncio.timeout(EVENT_TIMEOUT):
        await awaitable


def attribute(span: ReadableSpan, key: str) -> AttributeValue | None:
    assert span.attributes is not None
    return span.attributes.get(key)


async def completed_after(client: InMemoryClient, *descriptions: str) -> list[ToolTask]:
    """Start Tasks in order and wait until each has been completed."""
    tasks = [await start_task(client, description) for description in descriptions]
    for task in tasks:
        _ = await ended(task)
    return tasks


@asynccontextmanager
async def running(
    capfire: CaptureLogfire,
    model: RecordingModel | HeldModel,
    middleware: Sequence[Middleware] = (),
) -> AsyncGenerator[InMemoryClient]:
    """Run a listener once both its streams are active; stop it afterwards."""
    server = Instance.create()
    for each in middleware:
        server.add_middleware(each)
    session = Session(partial(connect_agent, server), attempts=1)
    with tolerate_unclosed_push_stream():
        async with session, connect_agent(server) as client:
            listener = Listener(session, model.worker())
            task = asyncio.create_task(listener.run())
            await wait_for_logs(capfire, SUBSCRIBED, 2)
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
            tasks = await completed_after(client, "One.", "Two.")
            finals = [await ended(task) for task in tasks]
        ids = [task.task_id for task in tasks]
        assert model.prompts == ["One.", "Two."]
        assert [final.status for final in finals] == ["completed", "completed"]
        assert outcome_of(finals[0]).structured_content == RESULT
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
            failing = await start_task(client, "Will fail.")
            passing = await start_task(client, "Fine.")
            second = await ended(passing)
            first = await ended(failing)
        assert outcome_of(first).is_error is True
        assert outcome_of(second).structured_content == RESULT
        [failed] = logs(capfire, "task failed {task_id}")
        assert attribute(failed, "task_id") == failing.task_id
        assert attribute(failed, "logfire.level_num") == 17
        assert [event.name for event in failed.events] == ["exception"]

    @pytest.mark.asyncio
    async def test_the_active_subscription_is_announced(
        self, capfire: CaptureLogfire
    ) -> None:
        async with running(capfire, RecordingModel()):
            subscribed = logs(capfire, SUBSCRIBED)
        assert [attribute(log, "logfire.msg") for log in subscribed] == [
            "subscribed to task.created",
            "subscribed to task.cancelled",
        ]
        assert [attribute(log, "event_type") for log in subscribed] == [
            TASK_CREATED,
            TASK_CANCELLED,
        ]
        assert [attribute(log, "logfire.level_num") for log in subscribed] == [9, 9]
        assert [attribute(log, "task_id") for log in subscribed] == [None, None]

    @pytest.mark.parametrize("first", [TASK_CREATED, TASK_CANCELLED])
    @pytest.mark.asyncio
    async def test_the_announcement_waits_for_both_streams(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch, first: str
    ) -> None:
        second = TASK_CANCELLED if first == TASK_CREATED else TASK_CREATED
        opened = relayed(monkeypatch, TASK_CREATED, TASK_CANCELLED, start=False)
        polls = Polls()
        server = Instance.create()
        server.add_middleware(polls)
        with tolerate_unclosed_push_stream():
            async with Session(partial(connect_agent, server), attempts=1) as session:
                task = asyncio.create_task(
                    Listener(session, RecordingModel().worker()).run()
                )
                async with asyncio.timeout(EVENT_TIMEOUT):
                    for relay in (
                        await opened.nth(first),
                        await opened.nth(second),
                    ):
                        _ = await relay.started.wait()
                    (await opened.nth(first)).start.set()
                    await confirmed(await opened.nth(first))
                    await asyncio.sleep(10 * ACTIVATION_POLL_SECONDS)
                    before = len(logs(capfire, SUBSCRIBED))
                    (await opened.nth(second)).start.set()
                    await wait_for_logs(capfire, SUBSCRIBED, 2)
                _ = task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        subscribed = logs(capfire, SUBSCRIBED)
        assert polls.names == [TASK_CANCELLED, TASK_CREATED]
        assert before == 0
        assert [attribute(log, "event_type") for log in subscribed] == [
            TASK_CREATED,
            TASK_CANCELLED,
        ]

    @pytest.mark.asyncio
    async def test_a_rejected_stream_is_never_announced_and_ends_the_listener(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(Subscription, "open", only(TASK_CREATED, Rejecting))
        server = Instance.create()
        with tolerate_unclosed_push_stream():
            async with Session(partial(connect_agent, server), attempts=1) as session:
                listener = Listener(session, RecordingModel().worker())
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
        tracked = relayed(monkeypatch, TASK_CREATED, TASK_CANCELLED)
        processing = asyncio.Event()

        async def hang(
            _messages: list[ModelMessage], _info: AgentInfo
        ) -> ModelResponse:
            processing.set()
            _ = await asyncio.Event().wait()
            raise AssertionError

        server = Instance.create()
        with tolerate_unclosed_push_stream():
            async with (
                Session(partial(connect_agent, server), attempts=1) as session,
                connect_agent(server) as client,
            ):
                listener = Listener(session, Worker(FunctionModel(hang), server=SERVER))
                task = asyncio.create_task(listener.run())
                await wait_for_logs(capfire, SUBSCRIBED, 2)
                held = await start_task(client, "Held.")
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await processing.wait()
                _ = task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                await held.cancel()
                released = [
                    (await tracked.nth(TASK_CREATED)).released,
                    (await tracked.nth(TASK_CANCELLED)).released,
                ]
        assert released == [True, True]
        assert logs(capfire, STOPPED) == []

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
            if dropped or event_type != TASK_CREATED:
                return OPEN_SUBSCRIPTION(client, event_type, cursor=cursor)
            dropped.append(stream(client, event_type, cursor=cursor))
            return dropped[0]

        model = RecordingModel()
        monkeypatch.setattr(Subscription, "open", drop_first)
        monkeypatch.setattr(connection, "RETRY_INTERVAL_SECONDS", 0)
        async with running(capfire, model) as client:
            _ = await completed_after(client, "After.")
        [resubscribed] = logs(capfire, "resubscribing to {event_type} from {cursor}")
        assert model.prompts == ["After."]
        assert attribute(resubscribed, "cursor") == dropped[0].cursor
        expected_failures = 1 if stream is Failing else 0
        assert (
            len(logs(capfire, "event stream failed {event_type}")) == expected_failures
        )

    @pytest.mark.asyncio
    async def test_a_replayed_event_is_processed_once(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        interrupted: list[Interrupted[FastMCPTransport]] = []
        opened = asyncio.Event()

        def interrupt_first(
            client: InMemoryClient, event_type: str, *, cursor: str | None
        ) -> EventSubscription | Interrupted[FastMCPTransport]:
            if interrupted or event_type != TASK_CREATED:
                return OPEN_SUBSCRIPTION(client, event_type, cursor=cursor)
            interrupted.append(Interrupted(client, event_type, cursor=cursor))
            opened.set()
            return interrupted[0]

        monkeypatch.setattr(Subscription, "open", interrupt_first)
        monkeypatch.setattr(connection, "RETRY_INTERVAL_SECONDS", 0)
        model = RecordingModel()
        server = Instance.create()
        session = Session(partial(connect_agent, server), attempts=1)
        with tolerate_unclosed_push_stream():
            async with session, connect_agent(server) as client:
                listening = asyncio.create_task(Listener(session, model.worker()).run())
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await opened.wait()
                tasks = [
                    await start_task(client, description)
                    for description in ("One.", "Two.", "Three.")
                ]
                await wait_for_logs(capfire, "task created {task_id}", 3)
                interrupted[0].gate.set()
                for task in tasks:
                    _ = await ended(task)
                _ = listening.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await listening
        ids = [task.task_id for task in tasks]
        repeats = logs(capfire, "event repeated {event_type} {task_id}")
        runs = logs(capfire, "event agent task {task_id}")
        assert model.prompts == ["One.", "Two.", "Three."]
        assert [attribute(log, "task_id") for log in repeats] == ids[:2]
        assert [attribute(log, "event_type") for log in repeats] == ["task.created"] * 2
        assert [attribute(log, "logfire.level_num") for log in repeats] == [9, 9]
        assert [attribute(span, "task_id") for span in runs] == ids
        assert logs(capfire, "hand-back rejected {task_id}") == []

    @pytest.mark.asyncio
    async def test_a_protocol_error_answering_a_hand_back_stops_the_listener(
        self, capfire: CaptureLogfire
    ) -> None:
        server = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        server.add_middleware(unreachable.Rejecting("tools/call", HAND_BACK_TOOLS))
        model = RecordingModel()
        session = Session(partial(connect_agent, server), attempts=1)
        with tolerate_unclosed_push_stream():
            async with session, connect_agent(server) as client:
                listening = asyncio.create_task(Listener(session, model.worker()).run())
                await wait_for_logs(capfire, SUBSCRIBED, 2)
                _ = await start_task(client, "Invalid.")
                with pytest.raises(connection.PROTOCOL_ERROR, match="invalid"):
                    await asyncio.wait_for(listening, EVENT_TIMEOUT)
        assert model.prompts == ["Invalid."]
        assert logs(capfire, "hand-back failed {task_id}") == []

    @pytest.mark.asyncio
    async def test_a_task_cancelled_in_the_queue_is_never_started(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        model = HeldModel()
        recorder = HandBackRecorder()
        opened = relayed(monkeypatch, TASK_CANCELLED)
        async with running(capfire, model, [recorder]) as client:
            first = await start_task(client, "First.")
            await settle(model.entered.wait())
            second = await start_task(client, "Second.")
            await wait_for_logs(capfire, "task created {task_id}", 2)
            ending = f"{second.task_id}:ended"
            relay = await opened.nth(TASK_CANCELLED)
            relay.repeat(ending)
            await second.cancel()
            await settle(relay.delivered(ending, times=2))
            model.release.set()
            completed = await ended(first)
            await wait_for_logs(capfire, STOPPED, 1)
            cancelled = await ended(second)
        assert outcome_of(completed).structured_content == RESULT
        assert cancelled.status == "cancelled"
        assert model.runs == {"First.": 1}
        assert model.selections == {"First.": 1}
        [stopped] = logs(capfire, STOPPED)
        assert attribute(stopped, "task_id") == second.task_id
        assert attribute(stopped, "stage") == "queued"
        assert attribute(stopped, "logfire.level_num") == 9
        runs = logs(capfire, "event agent task {task_id}")
        assert [attribute(span, "task_id") for span in runs] == [first.task_id]
        received = logs(capfire, "event received {event_type} {task_id}")
        assert [attribute(log, "task_id") for log in received] == [first.task_id]
        assert recorder.for_task(second.task_id) == []
        assert recorder.for_task(first.task_id) == ["complete_task"]

    @pytest.mark.parametrize("stage", ["selection", "skill read", "run"])
    @pytest.mark.asyncio
    async def test_a_running_task_is_stopped_before_its_hand_back(
        self,
        capfire: CaptureLogfire,
        stage: Literal["selection", "skill read", "run"],
    ) -> None:
        model = HeldModel("selection" if stage == "selection" else "run")
        recorder = HandBackRecorder()
        unanswered = Unanswered()
        if stage == "skill read":
            unanswered.hold("skills/get")
        async with running(capfire, model, [recorder, unanswered]) as client:
            first = await start_task(client, "First.")
            await settle(
                (unanswered.held if stage == "skill read" else model.entered).wait()
            )
            await first.cancel()
            await wait_for_logs(capfire, STOPPED, 1)
            reads = unanswered.seen["skills/get"]
            model.release.set()
            unanswered.release()
            second = await start_task(client, "Second.")
            completed = await ended(second)
            stopped = await ended(first)
        assert stopped.status == "cancelled"
        assert outcome_of(completed).structured_content == RESULT
        [log] = logs(capfire, STOPPED)
        assert attribute(log, "task_id") == first.task_id
        assert attribute(log, "stage") == "running"
        assert attribute(log, "logfire.level_num") == 9
        [span] = [
            span
            for span in logs(capfire, "event agent task {task_id}")
            if attribute(span, "task_id") == first.task_id
        ]
        assert span.events == ()
        assert descends_from(capfire, log, span)
        assert model.selections["First."] == 1
        assert reads == (0 if stage == "selection" else 1)
        assert model.runs["First."] == (1 if stage == "run" else 0)
        assert recorder.for_task(first.task_id) == []
        assert logs(capfire, "task failed {task_id}") == []
        assert unanswered.seen["skills/get"] == reads + 1
        assert recorder.for_task(second.task_id) == ["complete_task"]

    @pytest.mark.asyncio
    async def test_a_late_cancellation_leaves_the_refused_hand_back(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        model = HeldModel()
        recorder = HandBackRecorder()
        opened = relayed(monkeypatch, TASK_CANCELLED)
        async with running(capfire, model, [recorder]) as client:
            relay = await opened.nth(TASK_CANCELLED)
            relay.release.clear()
            first = await start_task(client, "First.")
            await settle(model.entered.wait())
            await first.cancel()
            await settle(relay.holding.wait())
            model.release.set()
            await wait_for_logs(capfire, REJECTED, 1)
            relay.release.set()
            await settle(relay.delivered(f"{first.task_id}:ended"))
            second = await start_task(client, "Second.")
            completed = await ended(second)
            cancelled = await ended(first)
        assert cancelled.status == "cancelled"
        assert outcome_of(completed).structured_content == RESULT
        [rejected] = logs(capfire, REJECTED)
        assert attribute(rejected, "task_id") == first.task_id
        assert attribute(rejected, "logfire.level_num") == 13
        assert recorder.for_task(first.task_id) == ["complete_task"]
        assert logs(capfire, STOPPED) == []

    @pytest.mark.asyncio
    async def test_a_cancellation_saved_during_a_drop_still_stops_the_task(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        opened = Relays()

        def relay_cancelled(
            client: InMemoryClient, event_type: str, *, cursor: str | None
        ) -> EventSubscription | Relayed[FastMCPTransport]:
            if event_type != TASK_CANCELLED:
                return OPEN_SUBSCRIPTION(client, event_type, cursor=cursor)
            stream = Relayed(client, event_type, cursor=cursor)
            if TASK_CANCELLED in opened.opened:
                stream.start.clear()
            opened.add(stream)
            return stream

        monkeypatch.setattr(Subscription, "open", relay_cancelled)
        monkeypatch.setattr(connection, "RETRY_INTERVAL_SECONDS", 0)
        model = HeldModel()
        async with running(capfire, model) as client:
            independent = await listen(client, TASK_CANCELLED)
            first = await start_task(client, "First.")
            await settle(model.entered.wait())
            (await opened.nth(TASK_CANCELLED)).end()
            replacement = await opened.nth(TASK_CANCELLED, 1)
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await replacement.started.wait()
            await first.cancel()
            received = await asyncio.wait_for(independent, EVENT_TIMEOUT)
            replacement.start.set()
            await wait_for_logs(capfire, STOPPED, 1)
        assert [each.event_id for each in received] == [f"{first.task_id}:ended"]
        [stopped] = logs(capfire, STOPPED)
        assert attribute(stopped, "task_id") == first.task_id
        assert attribute(stopped, "stage") == "running"
        resubscribed = logs(capfire, "resubscribing to {event_type} from {cursor}")
        assert [attribute(log, "event_type") for log in resubscribed] == [
            TASK_CANCELLED
        ]
        assert logs(capfire, "event stream has a gap {event_type}") == []

    @pytest.mark.asyncio
    async def test_a_rejected_cancellation_stream_is_never_announced(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        model = HeldModel()
        monkeypatch.setattr(Subscription, "open", only(TASK_CANCELLED, Rejecting))
        server = Instance.create()
        with tolerate_unclosed_push_stream():
            async with Session(partial(connect_agent, server), attempts=1) as session:
                with pytest.raises(
                    connection.PROTOCOL_ERROR, match="events/stream rejected"
                ):
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        await Listener(session, model.worker()).run()
        assert logs(capfire, SUBSCRIBED) == []
        assert model.runs == {}

    @pytest.mark.asyncio
    async def test_a_failing_cancellation_stream_ends_the_listener_mid_task(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        model = HeldModel()
        recorder = HandBackRecorder()
        server = Instance.create()
        server.add_middleware(recorder)
        opened = relayed(monkeypatch, TASK_CREATED, TASK_CANCELLED)
        error = connection.MCP_ERROR(INVALID_REQUEST, "cancellations rejected")
        with tolerate_unclosed_push_stream():
            async with (
                Session(partial(connect_agent, server), attempts=1) as session,
                connect_agent(server) as client,
            ):
                listening = asyncio.create_task(Listener(session, model.worker()).run())
                await wait_for_logs(capfire, SUBSCRIBED, 2)
                first = await start_task(client, "First.")
                await settle(model.entered.wait())
                (await opened.nth(TASK_CANCELLED)).fail(error)
                with pytest.raises(connection.PROTOCOL_ERROR, match="rejected"):
                    await asyncio.wait_for(listening, EVENT_TIMEOUT)
        assert (await opened.nth(TASK_CANCELLED)).released
        assert (await opened.nth(TASK_CREATED)).released
        assert logs(capfire, STOPPED) == []
        assert recorder.for_task(first.task_id) == []

    @pytest.mark.asyncio
    async def test_a_shutdown_during_a_stop_still_ends_the_listener(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        entered = asyncio.Event()
        cleaning = asyncio.Event()
        opened = relayed(monkeypatch, TASK_CREATED, TASK_CANCELLED)
        server = Instance.create()
        with tolerate_unclosed_push_stream():
            async with (
                Session(partial(connect_agent, server), attempts=1) as session,
                connect_agent(server) as client,
            ):
                listening = asyncio.create_task(
                    Listener(session, cleaning_worker(entered, cleaning)).run()
                )
                await wait_for_logs(capfire, SUBSCRIBED, 2)
                first = await start_task(client, "First.")
                await settle(entered.wait())
                await first.cancel()
                await settle(cleaning.wait())
                _ = listening.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(listening, EVENT_TIMEOUT)
        assert (await opened.nth(TASK_CANCELLED)).released
        assert (await opened.nth(TASK_CREATED)).released
        assert logs(capfire, STOPPED) == []

    @pytest.mark.asyncio
    async def test_a_cancellation_stream_failing_after_a_stop_ends_the_listener(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        entered = asyncio.Event()
        cleaning = asyncio.Event()
        opened = relayed(monkeypatch, TASK_CREATED, TASK_CANCELLED)
        server = Instance.create()
        error = connection.MCP_ERROR(INVALID_REQUEST, "cancellations rejected")
        with tolerate_unclosed_push_stream():
            async with (
                Session(partial(connect_agent, server), attempts=1) as session,
                connect_agent(server) as client,
            ):
                listening = asyncio.create_task(
                    Listener(session, cleaning_worker(entered, cleaning)).run()
                )
                await wait_for_logs(capfire, SUBSCRIBED, 2)
                first = await start_task(client, "First.")
                await settle(entered.wait())
                await first.cancel()
                await settle(cleaning.wait())
                (await opened.nth(TASK_CANCELLED)).fail(error)
                try:
                    with pytest.raises(connection.PROTOCOL_ERROR, match="rejected"):
                        await asyncio.wait_for(asyncio.shield(listening), EVENT_TIMEOUT)
                finally:
                    _ = listening.cancel()
                    with suppress(asyncio.CancelledError, connection.PROTOCOL_ERROR):
                        await asyncio.wait_for(listening, EVENT_TIMEOUT)
        assert (await opened.nth(TASK_CANCELLED)).released
        assert (await opened.nth(TASK_CREATED)).released
        assert logs(capfire, STOPPED) == []
