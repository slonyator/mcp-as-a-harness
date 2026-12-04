"""Shared MCP contract: task schemas, event payloads and protocol names."""

from collections.abc import Callable
from typing import Annotated, Final, Literal, Self, override

from fastmcp import Client
from fastmcp.client.client import CallToolResult
from fastmcp.client.transports import ClientTransport
from fastmcp.skills import Skill
from fastmcp_events import EventOccurrence, EventSubscription
from pydantic import (
    BaseModel,
    Field,
    JsonValue,
    StringConstraints,
    TypeAdapter,
    model_validator,
)

TASK_CREATED: Final = "task.created"
TASK_COMPLETED: Final = "task.completed"

CREATE_TASK: Final = "create_task"
GET_TASK: Final = "get_task"
COMPLETE_TASK: Final = "complete_task"

SKILL_NAME: Final = "task-processing"
SKILL_URI: Final = "skill://task-processing/SKILL.md"
SKILL_FILE: Final = "SKILL.md"

NonEmptyStr = Annotated[str, StringConstraints(min_length=1)]
type TaskStatus = Literal["pending", "completed"]


class TaskResult(BaseModel):
    """The processed output of a task."""

    summary: NonEmptyStr
    keywords: list[NonEmptyStr] = Field(min_length=3, max_length=3)


class Task(BaseModel):
    """An application-level task record owned by the MCP server."""

    task_id: str
    description: NonEmptyStr
    status: TaskStatus
    result: TaskResult | None = None

    @model_validator(mode="after")
    def _result_matches_status(self) -> Self:
        if (self.status == "completed") != (self.result is not None):
            msg = "result must be set exactly when status is 'completed'"
            raise ValueError(msg)
        return self


class TaskCreated(BaseModel):
    """A task was created and is pending processing."""

    task_id: str


class TaskCompleted(BaseModel):
    """A task was completed and its result is available through get_task."""

    task_id: str


class _TaskCreatedOccurrence(BaseModel):
    data: TaskCreated


class _TaskCompletedOccurrence(BaseModel):
    data: TaskCompleted


class _TaskToolResult(BaseModel):
    structured_content: Task


_TOOL_RESULT: Final = TypeAdapter(CallToolResult)


class ActivatingSubscription(EventSubscription):
    """A push subscription that calls `on_active` when the server sends a frame.

    The server's first frame activates the stream and carries its cursor, so a
    stream is active once the subscription's cursor has been written from the
    wire.
    """

    on_active: Callable[[], None] | None = None

    @override
    def __setattr__(self, name: str, value: object) -> None:
        super().__setattr__(name, value)
        if name == "cursor" and self.on_active is not None:
            self.on_active()


def subscribe[TransportT: ClientTransport](
    client: Client[TransportT], event_type: str, *, cursor: str | None = None
) -> ActivatingSubscription:
    """Subscribe to an event type with push delivery, resuming after `cursor`."""
    return ActivatingSubscription(
        client,
        event_type,
        None,
        cursor=cursor,
        max_age_ms=None,
        max_events=None,
        min_poll_interval=1.0,
        delivery="push",
    )


def create_task_arguments(description: str) -> dict[str, JsonValue]:
    """Build create_task arguments."""
    return {"description": description}


def get_task_arguments(task_id: str) -> dict[str, JsonValue]:
    """Build get_task arguments."""
    return {"task_id": task_id}


def complete_task_arguments(task_id: str, result: TaskResult) -> dict[str, JsonValue]:
    """Build complete_task arguments with the result as a JSON object."""
    keywords: list[JsonValue] = [*result.keywords]
    return {
        "task_id": task_id,
        "result": {"summary": result.summary, "keywords": keywords},
    }


def task_created_from(occurrence: EventOccurrence) -> TaskCreated:
    """Validate a task.created occurrence's data as a TaskCreated payload."""
    raw = occurrence.model_dump_json(include={"data"})
    return _TaskCreatedOccurrence.model_validate_json(raw).data


def task_completed_from(occurrence: EventOccurrence) -> TaskCompleted:
    """Validate a task.completed occurrence's data as a TaskCompleted payload."""
    raw = occurrence.model_dump_json(include={"data"})
    return _TaskCompletedOccurrence.model_validate_json(raw).data


def task_from_result(result: CallToolResult) -> Task:
    """Validate a create_task, get_task or complete_task result as a Task."""
    raw = _TOOL_RESULT.dump_json(result, include={"structured_content"})
    return _TaskToolResult.model_validate_json(raw).structured_content


def skill_instructions(skill: Skill) -> str:
    """Decode a skill's SKILL.md and return the body after its frontmatter."""
    _, _, body = skill.files[SKILL_FILE].decode().partition("\n---\n")
    return body.strip()
