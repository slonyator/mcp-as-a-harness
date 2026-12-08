"""Task processing against in-memory servers."""

import pytest
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue
from pydantic import JsonValue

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
from tests.spans import logs
from tests.support.server_agent import (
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


class TestProcess:
    @pytest.mark.asyncio
    async def test_completes_a_pending_task_with_the_skill_body(self) -> None:
        model = RecordingModel()
        async with connect_agent(create_server()) as client:
            [occurrence] = await created_occurrences(
                client, ["Some text to summarize."]
            )
            await model.agent().process(client, occurrence)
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
    async def test_skips_a_completed_task(self, capfire: CaptureLogfire) -> None:
        model = RecordingModel()
        first = TaskResult(summary="Done earlier.", keywords=["x", "y", "z"])
        async with connect_agent(create_server()) as client:
            [occurrence] = await created_occurrences(client, ["Already handled."])
            task_id = occurrence.event_id
            _ = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments(task_id, first)
            )
            await model.agent().process(client, occurrence)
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
    async def test_logs_the_skill_and_the_run(self, capfire: CaptureLogfire) -> None:
        async with connect_agent(create_server()) as client:
            [occurrence] = await created_occurrences(client, ["Log me."])
            await RecordingModel().agent().process(client, occurrence)
        task_id = occurrence.event_id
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

    @pytest.mark.asyncio
    async def test_a_failed_run_is_logged_and_leaves_the_task_pending(
        self, capfire: CaptureLogfire
    ) -> None:
        model = RecordingModel(fail_on="Will fail.")
        async with connect_agent(create_server()) as client:
            [occurrence] = await created_occurrences(client, ["Will fail."])
            task_id = occurrence.event_id
            await model.agent().process(client, occurrence)
            task = task_from_result(
                await client.call_tool(GET_TASK, get_task_arguments(task_id))
            )
        assert task.status == "pending"
        [failed] = logs(capfire, "task failed {task_id}")
        assert attribute(failed, "task_id") == task_id
        assert attribute(failed, "logfire.level_num") == 17
        assert [event.name for event in failed.events] == ["exception"]

    @pytest.mark.asyncio
    async def test_a_malformed_event_is_logged_as_a_failure(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect_agent(create_server()) as client:
            [occurrence] = await created_occurrences(client, ["Malformed."])
            update: dict[str, JsonValue] = {"data": {}}
            malformed = occurrence.model_copy(update=update)
            await RecordingModel().agent().process(client, malformed)
        [failed] = logs(capfire, "task failed {task_id}")
        assert attribute(failed, "task_id") == occurrence.event_id
