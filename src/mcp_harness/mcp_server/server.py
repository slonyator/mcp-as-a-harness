"""FastMCP server factory with in-memory task state and native events."""

import asyncio
import contextvars
import functools
import secrets
from contextlib import aclosing
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import (
    Annotated,
    ClassVar,
    Final,
    Literal,
    NamedTuple,
    final,
    override,
)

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
    COMPLETE_TASK,
    FAIL_TASK,
    MCP_ERROR,
    PROCESS_TASK,
    PROTOCOL_ERROR,
    REVISE_TASK,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_CREATED,
    TASK_FAILED,
    NonEmptyStr,
    Refusal,
    Revision,
    TaskCancelled,
    TaskClaim,
    TaskCompleted,
    TaskCreated,
    TaskFailed,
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


type HandBack = Literal["resolved", "taken", "not_waiting"]


@dataclass(slots=True)
class Waiter:
    """A task body waiting for a hand-back, and the worker that claimed it."""

    future: asyncio.Future[TaskResult | str]
    claimant: str | None = None


@final
class Waiters:
    """The task bodies waiting for a hand-back, one per server instance."""

    def __init__(self, events: EventsExtension, timeout_seconds: float) -> None:
        """Bind the waiters to the server's events extension and the wait bound."""
        self._events = events
        self._timeout_seconds = timeout_seconds
        self._waiting: dict[str, Waiter] = {}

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
        self._waiting[task_id] = Waiter(future)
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
            del self._waiting[task_id]
        if isinstance(outcome, str):
            raise ToolError(outcome)
        return outcome

    def complete(
        self, task_id: str, result: TaskResult, claimant: str | None
    ) -> HandBack:
        """Hand a result to the waiting task, if this claimant may."""
        answer = self._resolve(task_id, result, claimant)
        if answer == "resolved":
            logfire.info("task completed {task_id}", task_id=task_id)
        return answer

    def fail(self, task_id: str, message: str, claimant: str | None) -> HandBack:
        """Fail the waiting task with a message, if this claimant may."""
        answer = self._resolve(task_id, message, claimant)
        if answer == "resolved":
            logfire.warning("task errored {task_id}", task_id=task_id)
        return answer

    def claim(self, task_id: str, claimant: str) -> TaskClaim:
        """Claim the waiting task for one claimant, until the task ends.

        Nothing is awaited between the check and the claim, so of two racing
        claimants exactly one is granted.
        """
        waiter = self._find(task_id)
        if waiter is None:
            return self._refuse(task_id, claimant, "not_waiting")
        if waiter.claimant is None:
            waiter.claimant = claimant
            logfire.info("task claimed {task_id}", task_id=task_id, claimant=claimant)
        if waiter.claimant != claimant:
            return self._refuse(task_id, claimant, "taken")
        return TaskClaim(outcome="granted")

    def _resolve(
        self, task_id: str, outcome: TaskResult | str, claimant: str | None
    ) -> HandBack:
        """Resolve the waiting task, unless another claimant holds it.

        Nothing is awaited between the check and the resolution, so no claim
        can land in between.
        """
        waiter = self._find(task_id)
        if waiter is None:
            return "not_waiting"
        if waiter.claimant not in (None, claimant):
            return "taken"
        waiter.future.set_result(outcome)
        return "resolved"

    def _find(self, task_id: str) -> Waiter | None:
        waiter = self._waiting.get(task_id)
        return None if waiter is None or waiter.future.done() else waiter

    @staticmethod
    def _refuse(
        task_id: str, claimant: str, outcome: Literal["taken", "not_waiting"]
    ) -> TaskClaim:
        logfire.info(
            "task claim refused {task_id}",
            task_id=task_id,
            claimant=claimant,
            outcome=outcome,
        )
        return TaskClaim(outcome=outcome)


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
            logfire.info("task ended without state {task_id}", task_id=task_id)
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
        committed = _Committed.model_validate_json(
            read.model_dump_json(include={"status", "result"})
        )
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
        _ = events.event(TASK_COMPLETED)(TaskCompleted)
        _ = events.event(TASK_FAILED)(TaskFailed)
        _ = events.event(TASK_CANCELLED)(TaskCancelled)
        endings = Endings(mcp, events, suffix)
        _ = events.source(endings.announce_endings)
        mcp.add_middleware(FollowTasks(endings))
        Instance._add_process_task(mcp, waiters, ledger)
        Instance._add_revise_task(mcp, waiters, ledger)
        Instance._add_claim_tool(mcp, waiters)
        Instance._add_complete_tool(mcp, waiters)
        Instance._add_fail_tool(mcp, waiters)

        return mcp

    @staticmethod
    def _not_waiting(task_id: str, tool: str, claimant: str | None) -> ToolResult:
        logfire.info(
            "hand-back refused {task_id}",
            task_id=task_id,
            tool=tool,
            claimant=claimant,
            outcome="not_waiting",
        )
        return ToolResult(content=Refusal.NOT_WAITING.text(task_id), is_error=True)

    @staticmethod
    def _claimed_by_another(
        task_id: str, tool: str, claimant: str | None
    ) -> ToolResult:
        logfire.info(
            "hand-back refused {task_id}",
            task_id=task_id,
            tool=tool,
            claimant=claimant,
            outcome="taken",
        )
        return ToolResult(
            content=Refusal.CLAIMED_BY_ANOTHER.text(task_id), is_error=True
        )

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
    def _add_claim_tool(mcp: FastMCP[None], waiters: Waiters) -> None:
        def claim_task(task_id: str, claimant: NonEmptyStr) -> TaskClaim:
            """Claim a waiting task for one worker before processing it.

            `claimant` is the worker's own id, unique to it and the same on every
            call. The claim lasts until the task ends.
            """
            return waiters.claim(task_id, claimant)

        _ = mcp.tool(claim_task, run_in_thread=False)

    @staticmethod
    def _add_complete_tool(mcp: FastMCP[None], waiters: Waiters) -> None:
        def complete_task(
            task_id: str, result: TaskResult, claimant: NonEmptyStr | None = None
        ) -> ToolResult:
            """Hand a result to a waiting task."""
            answer = waiters.complete(task_id, result, claimant)
            if answer == "resolved":
                return ToolResult(content=f"task {task_id} completed")
            if answer == "taken":
                return Instance._claimed_by_another(task_id, COMPLETE_TASK, claimant)
            return Instance._not_waiting(task_id, COMPLETE_TASK, claimant)

        _ = mcp.tool(complete_task, run_in_thread=False)

    @staticmethod
    def _add_fail_tool(mcp: FastMCP[None], waiters: Waiters) -> None:
        def fail_task(
            task_id: str, message: NonEmptyStr, claimant: NonEmptyStr | None = None
        ) -> ToolResult:
            """Fail a waiting task with a message."""
            answer = waiters.fail(task_id, message, claimant)
            if answer == "resolved":
                return ToolResult(content=f"task {task_id} failed")
            if answer == "taken":
                return Instance._claimed_by_another(task_id, FAIL_TASK, claimant)
            return Instance._not_waiting(task_id, FAIL_TASK, claimant)

        _ = mcp.tool(fail_task, run_in_thread=False)
