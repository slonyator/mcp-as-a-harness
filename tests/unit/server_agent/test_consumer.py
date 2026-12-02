"""The consumer loop and task processing against in-memory servers."""

import asyncio
from typing import final

import pytest
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue
from pydantic_ai.models.function import FunctionModel

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    GET_TASK,
    SKILL_URI,
    TASK_COMPLETED,
    Task,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    get_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.server import SKILLS_DIR
from mcp_harness.server_agent.consumer import (
    RESUBSCRIBE_DELAY_SECONDS,
    StreamLostError,
    build_agent,
    consume,
    process_task_created,
    task_created_stream,
)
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

SHIPPED_BODY = (
    (SKILLS_DIR / "task-processing" / "SKILL.md")
    .read_text(encoding="utf-8")
    .split("\n---\n", 1)[1]
    .strip()
)


async def fetch_task(client: InMemoryClient, task_id: str) -> Task:
    return task_from_result(
        await client.call_tool(GET_TASK, get_task_arguments(task_id))
    )


def attribute(span: ReadableSpan, key: str) -> AttributeValue | None:
    assert span.attributes is not None
    return span.attributes.get(key)


@final
class Sleeps:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


class TestConsume:
    @pytest.mark.asyncio
    async def test_failed_run_is_logged_and_consumption_continues(
        self,
        capfire: CaptureLogfire,
    ) -> None:
        model = RecordingModel(fail_on="Will fail.")
        sleeps = Sleeps()
        async with connect_agent(create_server()) as client:
            failing, passing = await created_occurrences(
                client, ["Will fail.", "Fine."]
            )
            opener = FakeOpener([FakeStream([failing, passing])])
            with pytest.raises(OpenedEnoughError):
                await consume(client, model.agent(), open_stream=opener, sleep=sleeps)
            first = await fetch_task(client, failing.event_id)
            second = await fetch_task(client, passing.event_id)
        assert first.status == "pending"
        assert first.result is None
        assert second.result == RESULT
        [failed] = logs(capfire, "task failed {task_id}")
        assert attribute(failed, "task_id") == failing.event_id
        assert attribute(failed, "logfire.level_num") == 17
        assert [event.name for event in failed.events] == ["exception"]

    @pytest.mark.asyncio
    async def test_events_are_processed_in_order(self, capfire: CaptureLogfire) -> None:
        model = RecordingModel()
        async with connect_agent(create_server()) as client:
            first, second = await created_occurrences(client, ["One.", "Two."])
            opener = FakeOpener([FakeStream([first, second])])
            with pytest.raises(OpenedEnoughError):
                await consume(client, model.agent(), open_stream=opener, sleep=Sleeps())
            tasks = [await fetch_task(client, o.event_id) for o in (first, second)]
        assert model.prompts == ["One.", "Two."]
        assert [task.status for task in tasks] == ["completed", "completed"]
        runs = logs(capfire, "agent run {task_id}")
        received = logs(capfire, "event received {event_type} {task_id}")
        assert [attribute(span, "task_id") for span in runs] == [
            first.event_id,
            second.event_id,
        ]
        first_end = runs[0].end_time
        second_start = received[1].start_time
        assert first_end is not None
        assert second_start is not None
        assert first_end <= second_start

    @pytest.mark.parametrize("error", [None, RuntimeError("stream dropped")])
    @pytest.mark.asyncio
    async def test_dropped_stream_resumes_from_cursor(
        self, capfire: CaptureLogfire, error: RuntimeError | None
    ) -> None:
        model = RecordingModel()
        sleeps = Sleeps()
        async with connect_agent(create_server()) as client:
            before, after = await created_occurrences(client, ["Before.", "After."])
            opener = FakeOpener(
                [
                    FakeStream([before], end_cursor="c-1", error=error),
                    FakeStream([after], end_cursor="c-2"),
                ]
            )
            with pytest.raises(OpenedEnoughError):
                await consume(client, model.agent(), open_stream=opener, sleep=sleeps)
            tasks = [await fetch_task(client, o.event_id) for o in (before, after)]
        assert opener.cursors == [None, "c-1", "c-2"]
        assert sleeps.calls == [RESUBSCRIBE_DELAY_SECONDS, RESUBSCRIBE_DELAY_SECONDS]
        assert [task.status for task in tasks] == ["completed", "completed"]
        resubscribed = logs(capfire, "resubscribing to {event_type} from {cursor}")
        assert [attribute(span, "cursor") for span in resubscribed] == ["c-1", "c-2"]
        expected_failures = 0 if error is None else 1
        assert (
            len(logs(capfire, "event stream failed {event_type}")) == expected_failures
        )

    @pytest.mark.asyncio
    async def test_ready_after_subscription_is_active(
        self, capfire: CaptureLogfire
    ) -> None:
        ready = asyncio.Event()
        async with connect_agent(create_server()) as client:
            opener = FakeOpener([FakeStream(block=True)])
            consumer = asyncio.create_task(
                consume(
                    client, RecordingModel().agent(), ready=ready, open_stream=opener
                )
            )
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await ready.wait()
            _ = consumer.cancel()
            with pytest.raises(asyncio.CancelledError):
                await consumer
        [subscribed] = logs(capfire, "subscribed to {event_type}")
        assert attribute(subscribed, "logfire.msg") == "subscribed to task.created"
        assert attribute(subscribed, "event_type") == "task.created"
        assert attribute(subscribed, "task_id") is None

    @pytest.mark.asyncio
    async def test_stream_end_without_session_raises(self) -> None:
        client = Client(FastMCPTransport(create_server()))
        opener = FakeOpener([FakeStream()])
        with pytest.raises(StreamLostError):
            await consume(client, RecordingModel().agent(), open_stream=opener)
        assert opener.cursors == [None]

    @pytest.mark.asyncio
    async def test_processes_live_events_from_a_push_subscription(self) -> None:
        model = RecordingModel()
        ready = asyncio.Event()
        extensions = [EventsClientExtension(), SkillsClientExtension()]
        client = Client(FastMCPTransport(create_server()), extensions=extensions)
        with tolerate_unclosed_push_stream():
            async with client:
                consumer = asyncio.create_task(
                    consume(client, model.agent(), ready=ready)
                )
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await ready.wait()
                completed = await listen(client, TASK_COMPLETED)
                task = task_from_result(
                    await client.call_tool(
                        CREATE_TASK, create_task_arguments("Live text.")
                    )
                )
                [occurrence] = await asyncio.wait_for(completed, EVENT_TIMEOUT)
                _ = consumer.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await consumer
        assert occurrence.event_id == task.task_id
        assert model.prompts == ["Live text."]


class TestTaskCreatedStream:
    @pytest.mark.asyncio
    async def test_default_stream_subscribes_from_cursor(self) -> None:
        async with connect_agent(create_server()) as client:
            stream = task_created_stream(client)("c-9")
        assert stream.cursor == "c-9"


class TestProcessTaskCreated:
    @pytest.mark.asyncio
    async def test_pending_task_is_processed_with_skill_body(self) -> None:
        model = RecordingModel()
        async with connect_agent(create_server()) as client:
            [occurrence] = await created_occurrences(
                client, ["Some text to summarize."]
            )
            await process_task_created(client, occurrence, model.agent())
            task = task_from_result(
                await client.call_tool(
                    GET_TASK, get_task_arguments(occurrence.event_id)
                )
            )
        assert model.instructions == [SHIPPED_BODY]
        assert model.prompts == ["Some text to summarize."]
        assert task.status == "completed"
        assert task.result == RESULT

    @pytest.mark.asyncio
    async def test_completed_task_is_skipped(self, capfire: CaptureLogfire) -> None:
        model = RecordingModel()
        first = TaskResult(summary="Done earlier.", keywords=["x", "y", "z"])
        async with connect_agent(create_server()) as client:
            [occurrence] = await created_occurrences(client, ["Already handled."])
            task_id = occurrence.event_id
            _ = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments(task_id, first)
            )
            await process_task_created(client, occurrence, model.agent())
            task = task_from_result(
                await client.call_tool(GET_TASK, get_task_arguments(task_id))
            )
        assert model.instructions == []
        assert task.result == first
        assert len(logs(capfire, "task completed {task_id}")) == 1
        [skipped] = logs(capfire, "task skipped {task_id} already completed")
        assert attribute(skipped, "task_id") == task_id
        assert (
            attribute(skipped, "logfire.msg")
            == f"task skipped {task_id} already completed"
        )
        assert logs(capfire, "skill loaded {skill_uri} for {task_id}") == []
        assert logs(capfire, "agent run {task_id}") == []

    @pytest.mark.asyncio
    async def test_processing_logs(self, capfire: CaptureLogfire) -> None:
        async with connect_agent(create_server()) as client:
            [occurrence] = await created_occurrences(client, ["Log me."])
            await process_task_created(client, occurrence, RecordingModel().agent())
        task_id = occurrence.event_id
        [received] = logs(capfire, "event received {event_type} {task_id}")
        assert (
            attribute(received, "logfire.msg")
            == f"event received task.created {task_id}"
        )
        assert attribute(received, "task_id") == task_id
        assert attribute(received, "event_type") == "task.created"
        [loaded] = logs(capfire, "skill loaded {skill_uri} for {task_id}")
        assert (
            attribute(loaded, "logfire.msg")
            == f"skill loaded {SKILL_URI} for {task_id}"
        )
        assert attribute(loaded, "task_id") == task_id
        [run] = logs(capfire, "agent run {task_id}")
        assert attribute(run, "logfire.span_type") == "span"
        assert attribute(run, "logfire.msg") == f"agent run {task_id}"
        assert attribute(run, "task_id") == task_id


class TestBuildAgent:
    @pytest.mark.asyncio
    async def test_validates_the_run_output_as_a_task_result(self) -> None:
        agent = build_agent("test")
        recorder = RecordingModel()

        with agent.override(model=FunctionModel(recorder)):
            run = await agent.run("Text.", instructions="Summarize.")

        assert run.output == RESULT
        assert recorder.instructions == ["Summarize."]
