"""process_task_created against an in-memory server with a FunctionModel."""

import pytest
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan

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
from mcp_harness.server_agent.processing import process_task_created
from tests.server_agent.helpers import (
    RESULT,
    RecordingModel,
    connect_agent,
    created_occurrences,
    logs,
)

pytestmark = pytest.mark.asyncio

SHIPPED_BODY = (
    (SKILLS_DIR / "task-processing" / "SKILL.md")
    .read_text(encoding="utf-8")
    .split("\n---\n", 1)[1]
    .strip()
)


def _attribute(span: ReadableSpan, key: str) -> object:
    assert span.attributes is not None
    return span.attributes.get(key)


async def test_pending_task_is_processed_with_skill_body() -> None:
    model = RecordingModel()
    async with connect_agent(create_server()) as client:
        [occurrence] = await created_occurrences(client, ["Some text to summarize."])
        await process_task_created(client, occurrence, model.agent())
        task = task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(occurrence.event_id))
        )
    assert model.instructions == [SHIPPED_BODY]
    assert not SHIPPED_BODY.startswith("---")
    assert "name: task-processing" not in SHIPPED_BODY
    assert model.prompts == ["Some text to summarize."]
    assert task.status == "completed"
    assert task.result == RESULT


async def test_completed_task_is_skipped(capfire: CaptureLogfire) -> None:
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
    assert _attribute(skipped, "task_id") == task_id
    assert (
        _attribute(skipped, "logfire.msg")
        == f"task skipped {task_id} already completed"
    )
    assert logs(capfire, "skill loaded {skill_uri} for {task_id}") == []
    assert logs(capfire, "agent run {task_id}") == []


async def test_processing_logs(capfire: CaptureLogfire) -> None:
    async with connect_agent(create_server()) as client:
        [occurrence] = await created_occurrences(client, ["Log me."])
        await process_task_created(client, occurrence, RecordingModel().agent())
    task_id = occurrence.event_id
    [received] = logs(capfire, "event received {event_type} {task_id}")
    assert (
        _attribute(received, "logfire.msg") == f"event received task.created {task_id}"
    )
    assert _attribute(received, "task_id") == task_id
    assert _attribute(received, "event_type") == "task.created"
    [loaded] = logs(capfire, "skill loaded {skill_uri} for {task_id}")
    assert (
        _attribute(loaded, "logfire.msg") == f"skill loaded {SKILL_URI} for {task_id}"
    )
    assert _attribute(loaded, "task_id") == task_id
    [run] = logs(capfire, "agent run {task_id}")
    assert _attribute(run, "logfire.span_type") == "span"
    assert _attribute(run, "logfire.msg") == f"agent run {task_id}"
    assert _attribute(run, "task_id") == task_id


async def test_failed_run_leaves_task_pending() -> None:
    async with connect_agent(create_server()) as client:
        [occurrence] = await created_occurrences(client, ["Will fail."])
        with pytest.raises(RuntimeError, match="model unavailable"):
            await process_task_created(
                client, occurrence, RecordingModel(fail_on="Will fail.").agent()
            )
        task = task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(occurrence.event_id))
        )
    assert task.status == "pending"
    assert task.result is None
