"""The listener against in-memory servers with a push subscription."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import partial

import pytest
from fastmcp.client.transports import FastMCPTransport
from fastmcp_events import EventSubscription
from fastmcp_tasks.client import ToolTask
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue
from pydantic_ai.messages import ModelMessage, ModelResponse
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.contract import (
    Session,
    Subscription,
    connection,
)
from mcp_harness.mcp_server import Instance
from mcp_harness.server_agent.events import Listener
from mcp_harness.server_agent.tasks import Worker
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    tolerate_unclosed_push_stream,
)
from tests.spans import logs
from tests.support import unreachable
from tests.support.client import wait_for_logs
from tests.support.hand_backs import HAND_BACK_TOOLS
from tests.support.server_agent import (
    RESULT,
    SERVER,
    RecordingModel,
    connect_agent,
)
from tests.support.streams import (
    OPEN_SUBSCRIPTION,
    Ending,
    Failing,
    Gated,
    Interrupted,
    Rejecting,
    Tracked,
)
from tests.support.tasks import ended, outcome_of, start_task

SUBSCRIBED = "subscribed to {event_type}"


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
    capfire: CaptureLogfire, model: RecordingModel
) -> AsyncGenerator[InMemoryClient]:
    """Run a listener once it is subscribed; stop it afterwards."""
    server = Instance.create()
    session = Session(partial(connect_agent, server), attempts=1)
    with tolerate_unclosed_push_stream():
        async with session, connect_agent(server) as client:
            listener = Listener(session, model.worker())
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

        monkeypatch.setattr(Subscription, "open", hold)
        server = Instance.create()
        with tolerate_unclosed_push_stream():
            async with Session(partial(connect_agent, server), attempts=1) as session:
                listener = Listener(session, RecordingModel().worker())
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
        monkeypatch.setattr(Subscription, "open", Rejecting)
        server = Instance.create()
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

        monkeypatch.setattr(Subscription, "open", track)
        server = Instance.create()
        with tolerate_unclosed_push_stream():
            async with (
                Session(partial(connect_agent, server), attempts=1) as session,
                connect_agent(server) as client,
            ):
                listener = Listener(session, Worker(FunctionModel(hang), server=SERVER))
                task = asyncio.create_task(listener.run())
                await wait_for_logs(capfire, SUBSCRIBED, 1)
                held = await start_task(client, "Held.")
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await processing.wait()
                _ = task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                await held.cancel()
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
            if interrupted:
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
                await wait_for_logs(capfire, SUBSCRIBED, 1)
                _ = await start_task(client, "Invalid.")
                with pytest.raises(connection.PROTOCOL_ERROR, match="invalid"):
                    await asyncio.wait_for(listening, EVENT_TIMEOUT)
        assert model.prompts == ["Invalid."]
        assert logs(capfire, "hand-back failed {task_id}") == []
