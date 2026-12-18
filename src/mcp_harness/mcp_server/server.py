"""FastMCP server factory with in-memory task state and native events."""

import asyncio
import contextvars
import functools
import secrets
from contextlib import aclosing
from datetime import timedelta
from pathlib import Path
from typing import Annotated, ClassVar, Final, NamedTuple, final, override

import logfire
from docket import Docket, ExecutionState
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.skills.provider import SkillsDirectoryProvider
from fastmcp.tools import ToolResult
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_events import EventFeed, EventsExtension
from fastmcp_tasks import TasksExtension
from fastmcp_tasks.context import get_task_context, get_task_scope
from fastmcp_tasks.handlers import tasks_get
from fastmcp_tasks.keys import build_task_key
from fastmcp_tasks.models import CreateTaskResult
from mcp.types import INVALID_PARAMS, CallToolRequestParams
from pydantic import BaseModel, ConfigDict, Field

from mcp_harness.contract import (
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_CREATED,
    TASK_FAILED,
    NonEmptyStr,
    TaskCancelled,
    TaskCompleted,
    TaskCreated,
    TaskFailed,
    TaskResult,
)
from mcp_harness.contract.connection import MCP_ERROR

SKILLS_DIR: Final = Path(__file__).parent / "skills"
DEFAULT_RESULT_TIMEOUT_SECONDS: Final = 300.0
EXECUTION_TTL: Final = timedelta(minutes=15)
REDELIVERY_TIMEOUT: Final = timedelta(minutes=20)
TASK_SLOTS: Final = 10
SOURCE_TEXT: Final = (
    "The full source text to process, not a shortened version or a reference to it."
)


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


class _Read(BaseModel):
    status: str
    result: _ReadResult | None = None

    @property
    def is_error(self) -> bool:
        """Whether the Task finished with an error result."""
        return self.result is not None and self.result.is_error


class _ReadResult(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(populate_by_name=True)

    is_error: bool = Field(default=False, alias="isError")


class Followed(NamedTuple):
    """A created Task to follow to its end, in the context that created it."""

    task_id: str
    key: str
    context: contextvars.Context


@final
class Endings:
    """Follows every created Task to its end and announces how it ended."""

    ENDED: Final = frozenset(
        {ExecutionState.COMPLETED, ExecutionState.FAILED, ExecutionState.CANCELLED}
    )

    def __init__(
        self, mcp: FastMCP[None], events: EventsExtension, docket_name: str
    ) -> None:
        """Bind the endings to their server, its events and its Docket."""
        self._mcp = mcp
        self._events = events
        self._docket_name = docket_name
        self._followed = asyncio.Queue[Followed]()

    async def follow(self, task_id: str, tool_name: str) -> None:
        """Queue a created Task, found by the tool that runs it, to be followed."""
        [tool] = [t for t in [await self._mcp.get_tool(tool_name)] if t is not None]
        key = build_task_key(get_task_scope(), task_id, "tool", tool.key)
        self._followed.put_nowait(Followed(task_id, key, contextvars.copy_context()))

    async def announce_endings(self, _feed: EventFeed) -> None:
        """Run for the server's lifetime, watching each followed Task."""
        watchers = set[asyncio.Task[None]]()
        try:
            async with Docket(
                name=self._docket_name,
                url=f"memory://{self._docket_name}",
                execution_ttl=EXECUTION_TTL,
            ) as docket:
                while True:
                    followed = await self._followed.get()
                    watcher = asyncio.create_task(
                        self._watch(docket, followed.key, followed.task_id),
                        context=followed.context,
                    )
                    watchers.add(watcher)
                    watcher.add_done_callback(
                        functools.partial(self._finished, watchers, followed.task_id),
                        context=followed.context,
                    )
        finally:
            for watcher in watchers:
                _ = watcher.cancel()

    @staticmethod
    def _finished(
        watchers: set[asyncio.Task[None]], task_id: str, watcher: asyncio.Task[None]
    ) -> None:
        watchers.discard(watcher)
        error = None if watcher.cancelled() else watcher.exception()
        if error is not None:
            logfire.warning(
                "task ending unwatched {task_id}", task_id=task_id, _exc_info=error
            )

    async def _watch(self, docket: Docket, key: str, task_id: str) -> None:
        [execution] = [e for e in [await docket.get_execution(key)] if e is not None]
        async with aclosing(execution.subscribe()) as events:
            async for event in events:
                if event["type"] == "state" and event["state"] in self.ENDED:
                    await self._announce(task_id)
                    return

    async def _announce(self, task_id: str) -> None:
        try:
            got = await tasks_get(self._mcp, task_id)
        except MCP_ERROR as error:
            if error.error.code != INVALID_PARAMS:
                raise
            return
        read = _Read.model_validate_json(got.model_dump_json())
        payload: TaskCompleted | TaskFailed | TaskCancelled
        if read.status == "cancelled":
            outcome, payload = "cancelled", TaskCancelled(task_id=task_id)
        elif read.status == "completed" and not read.is_error:
            outcome, payload = "completed", TaskCompleted(task_id=task_id)
        else:
            outcome, payload = "failed", TaskFailed(task_id=task_id)
        logfire.info("task ended {task_id}", task_id=task_id, outcome=outcome)
        await self._events.emit(payload, event_id=f"{task_id}:ended")


@final
class FollowTasks(Middleware):
    """Hands every Task a tool call creates to the endings."""

    def __init__(self, endings: Endings) -> None:
        """Bind the middleware to the endings that follow the Tasks."""
        self._endings = endings

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        """Follow the Task the call created, if it created one."""
        result = await call_next(context)
        created: ToolResult | CreateTaskResult = result
        if isinstance(created, CreateTaskResult):
            await self._endings.follow(created.task_id, context.message.name)
        return result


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
        _ = events.event(TASK_COMPLETED)(TaskCompleted)
        _ = events.event(TASK_FAILED)(TaskFailed)
        _ = events.event(TASK_CANCELLED)(TaskCancelled)
        endings = Endings(mcp, events, suffix)
        _ = events.source(endings.announce_endings)
        mcp.add_middleware(FollowTasks(endings))
        Instance._add_process_task(mcp, waiters)
        Instance._add_hand_back_tools(mcp, waiters)

        return mcp

    @staticmethod
    def _not_waiting(task_id: str) -> ToolResult:
        return ToolResult(content=f"task {task_id} is not waiting", is_error=True)

    @staticmethod
    def _add_process_task(mcp: FastMCP[None], waiters: Waiters) -> None:
        async def process_task(
            description: Annotated[NonEmptyStr, Field(description=SOURCE_TEXT)],
        ) -> TaskResult:
            """Summarize a text and extract three keywords from it.

            A worker does the work asynchronously as an MCP Task.
            """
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
