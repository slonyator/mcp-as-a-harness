import asyncio

import pytest
from fastmcp import FastMCP
from fastmcp.client.client import CallToolResult
from fastmcp.skills import Skill
from fastmcp_events import EventOccurrence, EventsExtension
from pydantic import BaseModel, TypeAdapter, ValidationError

from mcp_harness.contract import (
    SKILL_NAME,
    TASK_COMPLETED,
    TASK_CREATED,
    Task,
    TaskCompleted,
    TaskCreated,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    get_task_arguments,
    skill_instructions,
    task_completed_from,
    task_created_from,
    task_from_result,
)
from tests.conftest import EVENT_TIMEOUT, connect, listen

RESULT = TaskResult(summary="One sentence.", keywords=["a", "b", "c"])
TOOL_RESULT = TypeAdapter(CallToolResult)


@pytest.mark.parametrize(
    "keywords", [["a", "b"], ["a", "b", "c", "d"], ["a", "", "c"], []]
)
def test_task_result_rejects_bad_keywords(keywords: list[str]) -> None:
    with pytest.raises(ValidationError):
        _ = TaskResult(summary="One sentence.", keywords=keywords)


def test_task_result_rejects_empty_summary() -> None:
    with pytest.raises(ValidationError):
        _ = TaskResult(summary="", keywords=["a", "b", "c"])


def test_task_rejects_empty_description() -> None:
    with pytest.raises(ValidationError):
        _ = Task(task_id="t", description="", status="pending")


def test_task_rejects_completed_without_result() -> None:
    with pytest.raises(ValidationError, match="exactly when"):
        _ = Task(task_id="t", description="d", status="completed")


def test_task_rejects_pending_with_result() -> None:
    with pytest.raises(ValidationError, match="exactly when"):
        _ = Task(task_id="t", description="d", status="pending", result=RESULT)


def test_completed_task_accepts_result() -> None:
    task = Task(task_id="t", description="d", status="completed", result=RESULT)
    assert task.result == RESULT


async def _emitted(payload: BaseModel, event_type: str) -> EventOccurrence:
    server: FastMCP[None] = FastMCP("events")
    events = EventsExtension()
    server.add_extension(events)
    _ = events.event(event_type)(type(payload))
    async with connect(server) as client:
        received = await listen(client, event_type)
        await events.emit(payload, event_id="t")
        occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)
    return occurrences[0]


class _Unrelated(BaseModel):
    """An event payload that is not part of the contract."""

    other: str


@pytest.mark.asyncio
async def test_task_created_from_validates_data() -> None:
    occurrence = await _emitted(TaskCreated(task_id="t"), TASK_CREATED)
    assert task_created_from(occurrence) == TaskCreated(task_id="t")


@pytest.mark.asyncio
async def test_task_completed_from_validates_data() -> None:
    occurrence = await _emitted(TaskCompleted(task_id="t"), TASK_COMPLETED)
    assert task_completed_from(occurrence) == TaskCompleted(task_id="t")


@pytest.mark.asyncio
async def test_event_helpers_reject_unrelated_data() -> None:
    occurrence = await _emitted(_Unrelated(other="x"), "other.event")
    with pytest.raises(ValidationError):
        _ = task_created_from(occurrence)


def test_tool_arguments() -> None:
    assert create_task_arguments("d") == {"description": "d"}
    assert get_task_arguments("t") == {"task_id": "t"}
    assert complete_task_arguments("t", RESULT) == {"task_id": "t", "result": RESULT}


def test_task_from_result_validates_structured_content() -> None:
    task = Task(task_id="t", description="d", status="pending")
    content = task.model_dump_json()
    result = TOOL_RESULT.validate_json(
        f'{{"content": [], "meta": null, "structured_content": {content}}}'
    )
    assert task_from_result(result) == task


def test_task_from_result_rejects_missing_content() -> None:
    result = TOOL_RESULT.validate_json(
        '{"content": [], "meta": null, "structured_content": null}'
    )
    with pytest.raises(ValidationError):
        _ = task_from_result(result)


def test_skill_instructions_strips_frontmatter() -> None:
    frontmatter = f"---\nname: {SKILL_NAME}\ndescription: Summarize.\n---\n"
    skill = Skill.from_files({"SKILL.md": f"{frontmatter}\nDo it.\n"})
    assert skill_instructions(skill) == "Do it."
