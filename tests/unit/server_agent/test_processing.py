"""process_task_created against an in-memory server with a FunctionModel."""

import pytest
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue
from pydantic_ai.models.function import FunctionModel

from mcp_harness.contract import (
    COMPLETE_TASK,
    GET_TASK,
    SKILL_URI,
    TaskResult,
    complete_task_arguments,
    get_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.server import SKILLS_DIR
from mcp_harness.server_agent.processing import build_agent, process_task_created
from tests.spans import logs
from tests.unit.server_agent.helpers import (
    RESULT,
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


def attribute(span: ReadableSpan, key: str) -> AttributeValue | None:
    assert span.attributes is not None
    return span.attributes.get(key)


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
