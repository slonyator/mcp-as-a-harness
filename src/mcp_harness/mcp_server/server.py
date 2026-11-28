"""FastMCP server factory with in-memory task state and native events."""

from typing import Literal, final
from uuid import uuid4

import logfire
from fastmcp import FastMCP
from fastmcp_events import EventsExtension

from mcp_harness.contract import TASK_CREATED, Task, TaskCreated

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


def create_server() -> FastMCP[None]:
    """Build an isolated MCP server with fresh events and task state."""
    mcp: FastMCP[None] = FastMCP("mcp-harness")
    events = EventsExtension()
    mcp.add_extension(events)
    _ = events.event(TASK_CREATED)(TaskCreated)
    store = TaskStore(events)

    async def create_task(description: str) -> Task:
        """Create a pending task for the given text."""
        return await store.create(description, "client")

    _ = mcp.add_tool(create_task)

    return mcp
