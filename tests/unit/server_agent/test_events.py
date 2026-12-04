"""The listener against in-memory servers with a push subscription."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue

from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    TASK_COMPLETED,
    Task,
    create_task_arguments,
    get_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent import events
from mcp_harness.server_agent.events import Listener, ServerLostError
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    listen,
    tolerate_unclosed_push_stream,
)
from tests.spans import logs
from tests.support.server_agent import (
    RESULT,
    FakeOpener,
    FakeStream,
    OpenedEnoughError,
    RecordingModel,
    connect_agent,
    created_occurrences,
)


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
async def running(model: RecordingModel) -> AsyncGenerator[InMemoryClient]:
    """Run a listener once its subscription is active; stop it afterwards."""
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    client = Client(FastMCPTransport(create_server()), extensions=extensions)
    with tolerate_unclosed_push_stream():
        async with client:
            listener = Listener(client, model.agent())
            task = asyncio.create_task(listener.run())
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await listener.ready.wait()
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
        async with running(model) as client:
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
        async with running(model) as client:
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
    async def test_ready_is_set_after_the_subscription_is_active(
        self, capfire: CaptureLogfire
    ) -> None:
        async with running(RecordingModel()):
            subscribed = logs(capfire, "subscribed to {event_type}")
        [log] = subscribed
        assert attribute(log, "logfire.msg") == "subscribed to task.created"
        assert attribute(log, "event_type") == "task.created"
        assert attribute(log, "task_id") is None

    @pytest.mark.parametrize("error", [None, RuntimeError("stream dropped")])
    @pytest.mark.asyncio
    async def test_dropped_stream_resumes_from_cursor(
        self,
        capfire: CaptureLogfire,
        monkeypatch: pytest.MonkeyPatch,
        error: RuntimeError | None,
    ) -> None:
        model = RecordingModel()
        monkeypatch.setattr(events, "RESUBSCRIBE_DELAY_SECONDS", 0)
        async with connect_agent(create_server()) as client:
            before, after = await created_occurrences(client, ["Before.", "After."])
            opener = FakeOpener(
                [
                    FakeStream([before], end_cursor="c-1", error=error),
                    FakeStream([after], end_cursor="c-2"),
                ]
            )
            monkeypatch.setattr(events, "subscribe", opener)
            with pytest.raises(OpenedEnoughError):
                await Listener(client, model.agent()).run()
            tasks = [await fetch_task(client, o.event_id) for o in (before, after)]
        assert opener.cursors == [None, "c-1", "c-2"]
        assert [task.status for task in tasks] == ["completed", "completed"]
        resubscribed = logs(capfire, "resubscribing to {event_type} from {cursor}")
        assert [attribute(span, "cursor") for span in resubscribed] == ["c-1", "c-2"]
        expected_failures = 0 if error is None else 1
        assert (
            len(logs(capfire, "event stream failed {event_type}")) == expected_failures
        )

    @pytest.mark.asyncio
    async def test_stream_end_without_session_raises(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        client = Client(FastMCPTransport(create_server()))
        opener = FakeOpener([FakeStream()])
        monkeypatch.setattr(events, "subscribe", opener)
        with pytest.raises(ServerLostError):
            await Listener(client, RecordingModel().agent()).run()
        assert opener.cursors == [None]
