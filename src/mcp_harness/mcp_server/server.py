"""FastMCP server factory with in-memory task state and native events."""

from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from pathlib import Path
from typing import Final, Literal, final
from uuid import uuid4

import logfire
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.skills.provider import SkillsDirectoryProvider
from fastmcp_events import EventsExtension

from mcp_harness.contract import (
    TASK_COMPLETED,
    TASK_CREATED,
    Task,
    TaskCompleted,
    TaskCreated,
    TaskResult,
)
from mcp_harness.mcp_server.timer import AUTONOMOUS_DESCRIPTION, AutonomousTimer

SKILLS_DIR: Final = Path(__file__).parent / "skills"
type TaskSource = Literal["client", "timer"]


@final
class TaskStore:
    """In-memory task state and event emission for one server instance."""

    def __init__(self, events: EventsExtension) -> None:
        """Bind the store to the server's events extension."""
        self._events = events
        self._tasks: dict[str, Task] = {}

    async def create(self, description: str, source: TaskSource) -> Task:
        """Store a pending task and emit task.created."""
        task = Task(task_id=uuid4().hex, description=description, status="pending")
        self._tasks[task.task_id] = task
        await self._events.emit(
            TaskCreated(task_id=task.task_id), event_id=task.task_id
        )
        logfire.info(
            "task created {task_id} source={source}",
            task_id=task.task_id,
            source=source,
        )
        return task

    async def create_autonomous(self) -> None:
        """Create the predefined timer task through the shared creation path."""
        _ = await self.create(AUTONOMOUS_DESCRIPTION, "timer")

    def get(self, task_id: str) -> Task:
        """Return the stored task or raise ToolError for an unknown ID."""
        try:
            return self._tasks[task_id]
        except KeyError:
            msg = f"Unknown task_id: {task_id}"
            raise ToolError(msg) from None

    async def complete(self, task_id: str, result: TaskResult) -> Task:
        """Complete a task once, emit task.completed and log; first result wins."""
        stored = self.get(task_id)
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


def _timer_lifespan(
    timer: AutonomousTimer,
) -> Callable[[FastMCP[None]], AbstractAsyncContextManager[None]]:
    @asynccontextmanager
    async def lifespan(_server: FastMCP[None]) -> AsyncGenerator[None]:
        async with timer.running():
            yield

    return lifespan


def create_server(*, autonomous_delay_seconds: float | None = None) -> FastMCP[None]:
    """Build an isolated MCP server; a delay enables the one-shot timer task."""
    events = EventsExtension()
    store = TaskStore(events)

    timer = AutonomousTimer(store.create_autonomous, autonomous_delay_seconds)

    mcp: FastMCP[None] = FastMCP(
        "mcp-harness",
        lifespan=_timer_lifespan(timer),
        providers=[SkillsDirectoryProvider(SKILLS_DIR)],
    )
    mcp.add_extension(events)
    _ = events.event(TASK_CREATED)(TaskCreated)
    _ = events.event(TASK_COMPLETED)(TaskCompleted)

    async def create_task(description: str) -> Task:
        """Create a pending task for the given text."""
        return await store.create(description, "client")

    def get_task(task_id: str) -> Task:
        """Return the stored task."""
        return store.get(task_id)

    async def complete_task(task_id: str, result: TaskResult) -> Task:
        """Complete a task with its result; repeated calls return the first result."""
        return await store.complete(task_id, result)

    _ = mcp.add_tool(create_task)
    _ = mcp.add_tool(get_task)
    _ = mcp.add_tool(complete_task)

    return mcp
