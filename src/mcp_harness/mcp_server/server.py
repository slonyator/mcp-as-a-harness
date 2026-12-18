"""FastMCP server factory with in-memory task state and native events."""

import asyncio
import secrets
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Final, final

import logfire
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.skills.provider import SkillsDirectoryProvider
from fastmcp.tools import ToolResult
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_events import EventsExtension
from fastmcp_tasks import TasksExtension
from fastmcp_tasks.context import get_task_context
from fastmcp_tasks.handlers import tasks_get
from pydantic import BaseModel, Field, ValidationError

from mcp_harness.contract import (
    PROCESS_TASK,
    PROTOCOL_ERROR,
    REVISE_TASK,
    TASK_CREATED,
    NonEmptyStr,
    Revision,
    TaskCreated,
    TaskResult,
)

SKILLS_DIR: Final = Path(__file__).parent / "skills"
DEFAULT_RESULT_TIMEOUT_SECONDS: Final = 300.0
EXECUTION_TTL: Final = timedelta(minutes=15)
REDELIVERY_TIMEOUT: Final = timedelta(minutes=20)
TASK_SLOTS: Final = 10
FEEDBACK_TEXT: Final = "What the revision must fix in the earlier result."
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

    @staticmethod
    def task_id(tool: str) -> str:
        """The id of the running MCP Task, or a tool error outside one."""
        context = get_task_context()
        if context is None:
            msg = f"{tool} runs only as an MCP Task"
            raise ToolError(msg)
        return context.task_id

    async def wait(self, created: TaskCreated) -> TaskResult:
        """Announce the running MCP Task and wait for its hand-back."""
        task_id = created.task_id
        future = asyncio.Future[TaskResult | str]()
        self._futures[task_id] = future
        try:
            if created.revision is None:
                logfire.info("task created {task_id}", task_id=task_id)
            else:
                logfire.info(
                    "task created {task_id}",
                    task_id=task_id,
                    revision_of=created.revision.original_task_id,
                )
            await self._events.emit(created, event_id=task_id)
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


class _Outcome(BaseModel):
    is_error: bool = Field(default=False, alias="isError")
    structured_content: TaskResult | None = Field(
        default=None, alias="structuredContent"
    )


class _Committed(BaseModel):
    status: str
    result: _Outcome | None = None


class RefusalError(Exception):
    """A revision the server refuses."""


@final
class Ledger:
    """The originals the server can revise and the revisions it has seen."""

    def __init__(self, mcp: FastMCP[None]) -> None:
        """Bind the ledger to the server whose Task state it reads."""
        self._mcp = mcp
        self._descriptions: dict[str, str] = {}
        self._revisions: set[str] = set()
        self._claimed: set[str] = set()

    def record(self, task_id: str, description: str) -> None:
        """Remember the text of a process_task Task."""
        self._descriptions[task_id] = description

    def record_revision(self, task_id: str) -> None:
        """Remember a revise_task Task, which can never be revised."""
        self._revisions.add(task_id)

    async def admit(self, target: str, feedback: str) -> tuple[str, Revision]:
        """Claim the committed result of `target` for one revision.

        Raises:
            RefusalError: The target is a revision, has no committed result or was
                already revised.
        """
        if target in self._revisions:
            msg = f"task {target} is a revision"
            raise RefusalError(msg)
        description = self._descriptions.get(target)
        original_result = None if description is None else await self._committed(target)
        if description is None or original_result is None:
            msg = f"task {target} has no result to revise"
            raise RefusalError(msg)
        if target in self._claimed:
            msg = f"task {target} was already revised"
            raise RefusalError(msg)
        self._claimed.add(target)
        return description, Revision(
            original_task_id=target,
            original_result=original_result,
            feedback=feedback,
        )

    async def _committed(self, task_id: str) -> TaskResult | None:
        try:
            read = await tasks_get(self._mcp, task_id)
        except PROTOCOL_ERROR:
            return None
        try:
            committed = _Committed.model_validate_json(
                read.model_dump_json(include={"status", "result"})
            )
        except ValidationError:
            return None
        outcome = committed.result
        if committed.status != "completed" or outcome is None or outcome.is_error:
            return None
        return outcome.structured_content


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
        ledger = Ledger(mcp)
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
        Instance._add_process_task(mcp, waiters, ledger)
        Instance._add_revise_task(mcp, waiters, ledger)
        Instance._add_hand_back_tools(mcp, waiters)

        return mcp

    @staticmethod
    def _not_waiting(task_id: str) -> ToolResult:
        return ToolResult(content=f"task {task_id} is not waiting", is_error=True)

    @staticmethod
    def _add_process_task(mcp: FastMCP[None], waiters: Waiters, ledger: Ledger) -> None:
        async def process_task(
            description: Annotated[NonEmptyStr, Field(description=SOURCE_TEXT)],
        ) -> TaskResult:
            """Summarize a text and extract three keywords from it.

            A worker does the work asynchronously as an MCP Task.
            """
            task_id = waiters.task_id(PROCESS_TASK)
            ledger.record(task_id, description)
            return await waiters.wait(
                TaskCreated(task_id=task_id, description=description)
            )

        _ = mcp.tool(process_task, task=TaskConfig(mode="required"))

    @staticmethod
    def _add_revise_task(mcp: FastMCP[None], waiters: Waiters, ledger: Ledger) -> None:
        async def revise_task(
            task_id: Annotated[str, Field(description="The original Task's id.")],
            feedback: Annotated[NonEmptyStr, Field(description=FEEDBACK_TEXT)],
        ) -> TaskResult:
            """Revise the result of one completed process_task Task once, with feedback.

            A worker does the work asynchronously as an MCP Task.
            """
            revision_id = waiters.task_id(REVISE_TASK)
            ledger.record_revision(revision_id)
            try:
                description, revision = await ledger.admit(task_id, feedback)
            except RefusalError as refusal:
                reason = str(refusal)
                logfire.warning(
                    "revision refused {task_id}",
                    task_id=task_id,
                    revision_id=revision_id,
                    reason=reason,
                )
                raise ToolError(reason) from None
            return await waiters.wait(
                TaskCreated(
                    task_id=revision_id, description=description, revision=revision
                )
            )

        _ = mcp.tool(revise_task, task=TaskConfig(mode="required"))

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
