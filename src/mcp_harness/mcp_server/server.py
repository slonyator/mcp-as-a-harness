"""FastMCP server factory with in-memory task state and native events."""

import asyncio
import secrets
from datetime import timedelta
from pathlib import Path
from typing import Final, final
from uuid import uuid4

import logfire
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.skills.provider import SkillsDirectoryProvider
from fastmcp.tools import ToolResult
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_events import EventsExtension
from fastmcp_tasks import TasksExtension
from fastmcp_tasks.context import get_task_context
from pydantic import BaseModel, JsonValue

from mcp_harness.contract import (
    TASK_COMPLETED,
    TASK_CREATED,
    NonEmptyStr,
    Task,
    TaskCompleted,
    TaskCreated,
    TaskResult,
)

SKILLS_DIR: Final = Path(__file__).parent / "skills"
DEFAULT_RESULT_TIMEOUT_SECONDS: Final = 300.0
EXECUTION_TTL: Final = timedelta(minutes=15)
REDELIVERY_TIMEOUT: Final = timedelta(minutes=20)
TASK_SLOTS: Final = 10


class _AdvertisedOutput(BaseModel):
    output_schema: dict[str, JsonValue]


def _unknown_task(task_id: str) -> str:
    return f"Unknown task_id: {task_id}"


def _not_waiting(task_id: str) -> ToolResult:
    return ToolResult(content=f"task {task_id} is not waiting", is_error=True)


@final
class TaskStore:
    """In-memory task state and event emission for one server instance."""

    def __init__(self, events: EventsExtension) -> None:
        """Bind the store to the server's events extension."""
        self._events = events
        self._tasks: dict[str, Task] = {}

    async def create(self, description: str) -> Task:
        """Store a pending task and emit task.created."""
        task = Task(task_id=uuid4().hex, description=description, status="pending")
        self._tasks[task.task_id] = task
        logfire.info("task created {task_id}", task_id=task.task_id)
        await self._events.emit(
            TaskCreated(task_id=task.task_id, description=description),
            event_id=task.task_id,
        )
        return task

    def find(self, task_id: str) -> Task | None:
        """Return the stored task, or None for an unknown ID."""
        return self._tasks.get(task_id)

    async def complete(self, task_id: str, result: TaskResult) -> Task | None:
        """Complete a task once, emit task.completed and log; first result wins.

        An unknown ID gives None.
        """
        stored = self.find(task_id)
        if stored is None:
            return None
        if stored.status == "completed":
            return stored
        task = Task(
            task_id=task_id,
            description=stored.description,
            status="completed",
            result=result,
        )
        self._tasks[task_id] = task
        await self._events.emit(TaskCompleted(task_id=task_id), event_id=task_id)
        logfire.info("task completed {task_id}", task_id=task_id)
        return task


@final
class Waiters:
    """The process_task bodies waiting for a hand-back, one per server instance."""

    def __init__(self, events: EventsExtension, timeout_seconds: float) -> None:
        """Bind the waiters to the server's events extension and the wait bound."""
        self._events = events
        self._timeout_seconds = timeout_seconds
        self._futures: dict[str, asyncio.Future[TaskResult | str]] = {}

    async def wait(self, description: str) -> TaskResult:
        """Announce the running MCP Task and wait for its hand-back."""
        context = get_task_context()
        if context is None:
            msg = "process_task runs only as an MCP Task"
            raise ToolError(msg)
        task_id = context.task_id
        future = asyncio.Future[TaskResult | str]()
        self._futures[task_id] = future
        try:
            logfire.info("task created {task_id}", task_id=task_id)
            await self._events.emit(
                TaskCreated(task_id=task_id, description=description),
                event_id=task_id,
            )
            async with asyncio.timeout(self._timeout_seconds):
                outcome = await future
        except TimeoutError:
            logfire.warning("task timed out {task_id}", task_id=task_id)
            msg = f"no result within {self._timeout_seconds:g}s"
            raise ToolError(msg) from None
        finally:
            del self._futures[task_id]
        if isinstance(outcome, str):
            raise ToolError(outcome)
        return outcome

    def complete(self, task_id: str, result: TaskResult) -> bool:
        """Hand a result to the waiting task; false when none is waiting."""
        if not self._resolve(task_id, result):
            return False
        logfire.info("task completed {task_id}", task_id=task_id)
        return True

    def fail(self, task_id: str, message: str) -> bool:
        """Fail the waiting task with a message; false when none is waiting."""
        if not self._resolve(task_id, message):
            return False
        logfire.warning("task errored {task_id}", task_id=task_id)
        return True

    def _resolve(self, task_id: str, outcome: TaskResult | str) -> bool:
        future = self._futures.get(task_id)
        if future is None or future.done():
            return False
        future.set_result(outcome)
        return True


def _add_process_task(mcp: FastMCP[None], waiters: Waiters) -> None:
    async def process_task(description: NonEmptyStr) -> TaskResult:
        """Process a task as an MCP Task and return the handed-back result."""
        return await waiters.wait(description)

    _ = mcp.tool(process_task, task=TaskConfig(mode="required"))


def _add_hand_back_tools(
    mcp: FastMCP[None], store: TaskStore, waiters: Waiters
) -> None:
    async def complete_task(task_id: str, result: TaskResult) -> Task | ToolResult:
        """Hand a result to a waiting task or complete an app-level task."""
        if waiters.complete(task_id, result):
            return ToolResult(content=f"task {task_id} completed")
        stored = await store.complete(task_id, result)
        return _not_waiting(task_id) if stored is None else stored

    def fail_task(task_id: str, message: NonEmptyStr) -> ToolResult:
        """Fail a waiting task with a message."""
        if waiters.fail(task_id, message):
            return ToolResult(content=f"task {task_id} failed")
        return _not_waiting(task_id)

    _ = mcp.add_tool(complete_task)
    _ = mcp.add_tool(fail_task)


def create_server(
    *, result_timeout_seconds: float = DEFAULT_RESULT_TIMEOUT_SECONDS
) -> FastMCP[None]:
    """Build an isolated MCP server.

    FastMCP derives no output schema from a return type that includes
    ToolResult, so get_task advertises the one derived for create_task's Task.
    """
    events = EventsExtension()
    store = TaskStore(events)
    waiters = Waiters(events, result_timeout_seconds)

    mcp: FastMCP[None] = FastMCP(
        "mcp-harness",
        providers=[SkillsDirectoryProvider(SKILLS_DIR)],
    )
    mcp.add_extension(events)
    suffix = secrets.token_hex(16)
    mcp.add_extension(
        TasksExtension(
            url=f"memory://{suffix}",
            name=suffix,
            concurrency=TASK_SLOTS,
            execution_ttl=EXECUTION_TTL,
            redelivery_timeout=REDELIVERY_TIMEOUT,
            parent_task_spans=True,
        )
    )
    _ = events.event(TASK_CREATED)(TaskCreated)
    _ = events.event(TASK_COMPLETED)(TaskCompleted)

    async def create_task(description: str) -> Task:
        """Create a pending task for the given text."""
        return await store.create(description)

    def get_task(task_id: str) -> Task | ToolResult:
        """Return the stored task.

        An expected miss is returned: FastMCP records and logs what a tool raises.
        """
        task = store.find(task_id)
        if task is None:
            return ToolResult(content=_unknown_task(task_id), is_error=True)
        return task

    created = mcp.add_tool(create_task)
    advertised = _AdvertisedOutput.model_validate_json(
        created.model_dump_json(include={"output_schema"})
    )
    _ = mcp.tool(get_task, output_schema=advertised.output_schema)
    _add_process_task(mcp, waiters)
    _add_hand_back_tools(mcp, store, waiters)

    return mcp
