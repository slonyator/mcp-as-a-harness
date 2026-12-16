"""FastMCP server factory with in-memory task state and native events."""

import asyncio
import secrets
from datetime import timedelta
from pathlib import Path
from typing import Final, final

import logfire
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.skills.provider import SkillsDirectoryProvider
from fastmcp.tools import ToolResult
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_events import EventsExtension
from fastmcp_tasks import TasksExtension
from fastmcp_tasks.context import get_task_context
from starlette.requests import Request
from starlette.responses import Response

from mcp_harness.contract import (
    TASK_CREATED,
    NonEmptyStr,
    TaskCreated,
    TaskResult,
)

SKILLS_DIR: Final = Path(__file__).parent / "skills"
DEFAULT_RESULT_TIMEOUT_SECONDS: Final = 300.0
EXECUTION_TTL: Final = timedelta(minutes=15)
REDELIVERY_TIMEOUT: Final = timedelta(minutes=20)
TASK_SLOTS: Final = 10
HEALTH_PATH: Final = "/health"
HEALTH_BODY: Final = b'{"status":"ok"}'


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


@final
class Instance:
    """The MCP server of the harness."""

    @staticmethod
    def create(
        *, result_timeout_seconds: float = DEFAULT_RESULT_TIMEOUT_SECONDS
    ) -> FastMCP[None]:
        """Build an isolated MCP server."""
        events = EventsExtension()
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
        Instance._add_process_task(mcp, waiters)
        Instance._add_hand_back_tools(mcp, waiters)
        Instance._add_health_route(mcp)

        return mcp

    @staticmethod
    def _not_waiting(task_id: str) -> ToolResult:
        return ToolResult(content=f"task {task_id} is not waiting", is_error=True)

    @staticmethod
    def _add_process_task(mcp: FastMCP[None], waiters: Waiters) -> None:
        async def process_task(description: NonEmptyStr) -> TaskResult:
            """Process a task as an MCP Task and return the handed-back result."""
            return await waiters.wait(description)

        _ = mcp.tool(process_task, task=TaskConfig(mode="required"))

    @staticmethod
    def _add_hand_back_tools(mcp: FastMCP[None], waiters: Waiters) -> None:
        def complete_task(task_id: str, result: TaskResult) -> ToolResult:
            """Hand a result to a waiting task."""
            if waiters.complete(task_id, result):
                return ToolResult(content=f"task {task_id} completed")
            return Instance._not_waiting(task_id)

        def fail_task(task_id: str, message: NonEmptyStr) -> ToolResult:
            """Fail a waiting task with a message."""
            if waiters.fail(task_id, message):
                return ToolResult(content=f"task {task_id} failed")
            return Instance._not_waiting(task_id)

        _ = mcp.tool(complete_task, run_in_thread=False)
        _ = mcp.tool(fail_task, run_in_thread=False)

    @staticmethod
    def _add_health_route(mcp: FastMCP[None]) -> None:
        async def health(_request: Request) -> Response:
            """Answer a liveness probe once the HTTP app serves requests."""
            return Response(HEALTH_BODY, media_type="application/json")

        _ = mcp.custom_route(HEALTH_PATH, methods=["GET"])(health)
