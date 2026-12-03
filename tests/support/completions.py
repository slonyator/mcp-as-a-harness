"""An MCP server whose tasks, completions and fetches a test scripts."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import ClassVar, Final, final, override

from fastmcp import FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from fastmcp_events import EventsExtension
from pydantic import BaseModel, ConfigDict, JsonValue, TypeAdapter

from mcp_harness.client.broadcast import Completions
from mcp_harness.client.events import Connection
from mcp_harness.client.gateway import McpCompletionSource
from mcp_harness.contract import TASK_COMPLETED, Task, TaskResult
from tests.conftest import connect, tolerate_unclosed_push_stream

PAYLOAD: Final = TypeAdapter(dict[str, JsonValue])
RESULT: Final = TaskResult(summary="Done.", keywords=["one", "two", "three"])


class Published(BaseModel):
    """A task.completed payload that may also be malformed."""

    model_config: ClassVar[ConfigDict] = ConfigDict(extra="allow")

    task_id: str | None = None


@final
class HoldPolls(Middleware):
    """Answer no events/poll request until the gate is set."""

    def __init__(self) -> None:
        self.gate: asyncio.Event | None = None

    @override
    async def on_message[MessageT, ResultT](
        self,
        context: MiddlewareContext[MessageT],
        call_next: CallNext[MessageT, ResultT],
    ) -> ResultT:
        if context.method == "events/poll" and self.gate is not None:
            _ = await self.gate.wait()
        return await call_next(context)


@final
class ScriptedServer:
    """A server that stores the tasks a test completes and counts each read."""

    def __init__(self) -> None:
        self.tasks: dict[str, Task] = {}
        self.get_calls: list[str] = []
        self.unreadable: set[str] = set()
        self.fetch_gate: asyncio.Event | None = None
        self.polls = HoldPolls()
        self.events = EventsExtension()
        self.mcp: FastMCP[None] = FastMCP("scripted")
        self.mcp.add_extension(self.events)
        self.mcp.add_middleware(self.polls)
        _ = self.events.event(TASK_COMPLETED)(Published)

        async def get_task(task_id: str) -> dict[str, JsonValue] | ToolResult:
            self.get_calls.append(task_id)
            if self.fetch_gate is not None:
                _ = await self.fetch_gate.wait()
            if task_id in self.unreadable:
                return {"task_id": task_id}
            if task_id not in self.tasks:
                return ToolResult(content=f"Unknown task_id: {task_id}", is_error=True)
            return PAYLOAD.validate_json(self.tasks[task_id].model_dump_json())

        _ = self.mcp.add_tool(get_task)

    async def complete(self, task_id: str, description: str = "Some text.") -> Task:
        """Store the completed task, then publish its ID."""
        task = Task(
            task_id=task_id,
            description=description,
            status="completed",
            result=RESULT,
        )
        self.tasks[task_id] = task
        await self.publish(task_id)
        return task

    async def publish(self, task_id: str, event_id: str | None = None) -> None:
        """Publish a completion of `task_id` without storing a task."""
        await self.events.emit(Published(task_id=task_id), event_id=event_id)

    async def publish_malformed(self) -> None:
        """Publish an occurrence that carries no task ID."""
        await self.events.emit(Published.model_validate_json('{"other": 1}'))

    def hold_fetch(self) -> asyncio.Event:
        """Make `get_task` wait until the returned event is set."""
        self.fetch_gate = asyncio.Event()
        return self.fetch_gate

    def hold_subscribe(self) -> asyncio.Event:
        """Make later subscriptions wait until the returned event is set."""
        self.polls.gate = asyncio.Event()
        return self.polls.gate


@asynccontextmanager
async def started(scripted: ScriptedServer) -> AsyncGenerator[Completions]:
    completions = Completions()
    with tolerate_unclosed_push_stream():
        async with (
            Connection(lambda: connect(scripted.mcp), attempts=1) as events,
            completions.running(McpCompletionSource(events)),
        ):
            yield completions
