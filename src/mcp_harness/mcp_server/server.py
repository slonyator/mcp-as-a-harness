"""FastMCP server factory with in-memory task state and native events."""

import asyncio
import contextvars
import functools
import secrets
from collections.abc import Sequence
from contextlib import aclosing, suppress
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import (
    Annotated,
    Final,
    Literal,
    NamedTuple,
    cast,
    final,
    override,
)

import logfire
from docket import Docket, ExecutionState
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_http_request
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.skills.provider import SkillsDirectoryProvider
from fastmcp.tools import Tool, ToolResult
from fastmcp.utilities.json_schema import compress_schema
from fastmcp.utilities.tasks import TaskConfig
from fastmcp_events import EventFeed, EventsExtension
from fastmcp_tasks import TasksExtension
from fastmcp_tasks.context import get_task_context, get_task_scope
from fastmcp_tasks.handlers import tasks_get
from fastmcp_tasks.keys import build_task_key
from fastmcp_tasks.models import CreateTaskResult
from mcp.types import (
    INVALID_PARAMS,
    CallToolRequestParams,
    ListToolsRequest,
    ToolAnnotations,
)
from pydantic import Field, JsonValue
from starlette.requests import Request
from starlette.types import Message

from mcp_harness.contract import (
    MCP_ERROR,
    REPORT_FAILURE,
    SUBMIT_RESULT,
    WORK_AVAILABLE,
    WORK_CANCELLED,
    WORK_COMPLETED,
    WORK_FAILED,
    WORKER_EXTENSION,
    WORKER_TOOLS,
    NonEmptyStr,
    Refusal,
    TaskCancelled,
    TaskClaim,
    TaskCompleted,
    TaskCreated,
    TaskFailed,
    TaskResult,
    TaskStatus,
    Translation,
)
from mcp_harness.mcp_server.deployment import STOPPING_KEY, STOPPING_TEXT
from mcp_harness.mcp_server.translation import Steps

SKILLS_DIR: Final = Path(__file__).parent / "skills"
DEFAULT_RESULT_TIMEOUT_SECONDS: Final = 300.0
EXECUTION_TTL: Final = timedelta(minutes=15)
REDELIVERY_TIMEOUT: Final = timedelta(minutes=20)
TASK_SLOTS: Final = 10
SOURCE_TEXT: Final = (
    "The full source text to process, not a shortened version or a reference to it."
)
TASK_ID: Final = f"The id of the task, carried by its {WORK_AVAILABLE} event."
CLAIMANT: Final = (
    "The worker's own id, the same on every call. On a hand-back it must be the "
    "id that claimed the task."
)
OPTIONAL_CLAIMANT: Final = (
    f"{CLAIMANT} It may be omitted only for an unclaimed analysis task."
)
RESULT_OUTPUT: Final = (
    "The processed output: one summary sentence and three keywords, or the "
    "translation when the task's event names a step."
)
FAILURE_MESSAGE: Final = "Why the task failed."


@dataclass(slots=True)
class Waiter:
    """A task body waiting for a hand-back, and the worker that claimed it.

    It takes only a result of the type it waits for, and nothing from the
    worker it excludes.
    """

    future: asyncio.Future[TaskResult | Translation | str]
    result: type[TaskResult | Translation]
    excluded: str | None
    claimant: str | None = None

    def refusal(
        self, outcome: TaskResult | Translation | str, claimant: str | None
    ) -> Literal["taken", "excluded", "anonymous", "mismatched"] | None:
        """Why the hand-back of `outcome` from `claimant` is refused, if it is."""
        if self.result is Translation and claimant is None:
            return "anonymous"
        if claimant is not None and claimant == self.excluded:
            return "excluded"
        if self.claimant not in (None, claimant):
            return "taken"
        if not isinstance(outcome, (str, self.result)):
            return "mismatched"
        return None


@final
class Waiters:
    """The task bodies waiting for a hand-back, one per server instance."""

    def __init__(self, events: EventsExtension, timeout_seconds: float) -> None:
        """Bind the waiters to the server's events extension and the wait bound."""
        self._events = events
        self._timeout_seconds = timeout_seconds
        self._waiting: dict[str, Waiter] = {}

    @staticmethod
    def task_id() -> str:
        """The id of the running MCP Task, or a new id for a plain call."""
        context = get_task_context()
        return secrets.token_urlsafe(32) if context is None else context.task_id

    def bound(self) -> float:
        """The time on the running loop at which a wait that starts now ends."""
        return asyncio.get_running_loop().time() + self._timeout_seconds

    async def wait[ResultT: (TaskResult, Translation)](
        self,
        created: TaskCreated,
        *,
        result: type[ResultT],
        excluded: str | None = None,
        until: float | None = None,
    ) -> tuple[ResultT, str | None]:
        """Announce the work and wait for its hand-back.

        The wait ends at `until`, or after the bound when none is given. It
        answers the result with the worker that handed it back, and takes
        neither a claim nor a hand-back from the `excluded` worker.
        """
        task_id = created.task_id
        if until is not None and self._remaining(until) <= 0:
            logfire.warning("work past its deadline {task_id}", task_id=task_id)
            raise self._no_result()
        future = asyncio.Future[TaskResult | Translation | str]()
        waiter = Waiter(future, result, excluded)
        self._waiting[task_id] = waiter
        watcher = (
            None
            if get_task_context() is not None
            else asyncio.create_task(self._end_with_caller(future))
        )
        try:
            logfire.info("task created {task_id}", task_id=task_id)
            await self._events.emit(created, event_id=task_id)
            async with asyncio.timeout(self._remaining(until)):
                outcome = await future
        except TimeoutError:
            logfire.warning("task timed out {task_id}", task_id=task_id)
            raise self._no_result() from None
        finally:
            del self._waiting[task_id]
            if watcher is not None:
                _ = watcher.cancel()
        if isinstance(outcome, str):
            raise ToolError(outcome)
        return result.model_validate(outcome), waiter.claimant

    def _no_result(self) -> ToolError:
        return ToolError(f"no result within {self._timeout_seconds:g}s")

    def _remaining(self, until: float | None) -> float:
        if until is None:
            return self._timeout_seconds
        return until - asyncio.get_running_loop().time()

    @staticmethod
    async def _end_with_caller(
        future: asyncio.Future[TaskResult | Translation | str],
    ) -> None:
        """End the wait when the caller's connection closes or the server stops.

        The request body is already read, so the only message the server can
        still receive is the disconnect.
        """
        try:
            request = get_http_request()
        except RuntimeError:
            return
        stopping = cast("asyncio.Event | None", request.scope.get(STOPPING_KEY))
        disconnected = asyncio.create_task(Waiters._received(request))
        watched = {disconnected}
        if stopping is not None:
            watched.add(asyncio.create_task(Waiters._stopped(stopping)))
        try:
            done, _ = await asyncio.wait(watched, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in watched:
                _ = task.cancel()
        reason = "the caller disconnected" if disconnected in done else STOPPING_TEXT
        with suppress(asyncio.InvalidStateError):
            future.set_result(reason)

    @staticmethod
    async def _received(request: Request) -> Message:
        return await request.receive()

    @staticmethod
    async def _stopped(stopping: asyncio.Event) -> Message:
        _ = await stopping.wait()
        return {"type": "mcp.stopping"}

    def hand_back(
        self,
        task_id: str,
        tool: str,
        outcome: TaskResult | Translation | str,
        claimant: str | None,
    ) -> ToolResult:
        """Hand a result, or a failure message, to the waiting task.

        Nothing is awaited between the check and the resolution, so no claim
        can land in between. A refusal is a tool error result with its reason.
        """
        waiter = self._find(task_id)
        if waiter is None:
            return self._refuse_hand_back(task_id, tool, claimant, "not_waiting")
        refusal = waiter.refusal(outcome, claimant)
        if refusal is not None:
            return self._refuse_hand_back(task_id, tool, claimant, refusal)
        waiter.claimant = claimant
        waiter.future.set_result(outcome)
        if isinstance(outcome, str):
            logfire.warning("task errored {task_id}", task_id=task_id)
            return ToolResult(content=f"task {task_id} failed")
        logfire.info("task completed {task_id}", task_id=task_id)
        return ToolResult(content=f"task {task_id} completed")

    def claim(self, task_id: str, claimant: str) -> TaskClaim:
        """Claim the waiting task for one claimant, until the task ends.

        Nothing is awaited between the check and the claim, so of two racing
        claimants exactly one is granted.
        """
        waiter = self._find(task_id)
        if waiter is None:
            return self._refuse(task_id, claimant, "not_waiting")
        if claimant == waiter.excluded:
            return self._refuse(task_id, claimant, "excluded")
        if waiter.claimant is None:
            waiter.claimant = claimant
            logfire.info("task claimed {task_id}", task_id=task_id, claimant=claimant)
        if waiter.claimant != claimant:
            return self._refuse(task_id, claimant, "taken")
        return TaskClaim(outcome="granted")

    def _find(self, task_id: str) -> Waiter | None:
        waiter = self._waiting.get(task_id)
        return None if waiter is None or waiter.future.done() else waiter

    @staticmethod
    def _refuse(
        task_id: str,
        claimant: str,
        outcome: Literal["taken", "not_waiting", "excluded"],
    ) -> TaskClaim:
        logfire.info(
            "task claim refused {task_id}",
            task_id=task_id,
            claimant=claimant,
            outcome=outcome,
        )
        return TaskClaim(outcome=outcome)

    @staticmethod
    def _refuse_hand_back(
        task_id: str,
        tool: str,
        claimant: str | None,
        outcome: Literal["taken", "not_waiting", "excluded", "anonymous", "mismatched"],
    ) -> ToolResult:
        logfire.info(
            "hand-back refused {task_id}",
            task_id=task_id,
            tool=tool,
            claimant=claimant,
            outcome=outcome,
        )
        reasons = {
            "taken": Refusal.CLAIMED_BY_ANOTHER.text(task_id),
            "not_waiting": Refusal.NOT_WAITING.text(task_id),
            "anonymous": Refusal.ANONYMOUS.text(task_id),
            "excluded": Refusal.EXCLUDED.text(task_id),
            "mismatched": f"task {task_id} takes another kind of result",
        }
        return ToolResult(content=reasons[outcome], is_error=True)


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
        status = TaskStatus.model_validate_json(got.model_dump_json()).outcome()
        payload: TaskCompleted | TaskFailed | TaskCancelled
        if status == "cancelled":
            outcome, payload = "cancelled", TaskCancelled(task_id=task_id)
        elif status == "completed":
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
class WorkersOnly(Middleware):
    """Keeps the worker tools for the sessions that declare a worker.

    Any other session is listed none of them, and its call of one is a tool
    error result that leaves the task as it was.
    """

    @override
    async def on_list_tools(
        self,
        context: MiddlewareContext[ListToolsRequest],
        call_next: CallNext[ListToolsRequest, Sequence[Tool]],
    ) -> Sequence[Tool]:
        """List the worker tools to a worker only, and log the tools listed."""
        tools = await call_next(context)
        listed = (
            tools
            if self._is_worker(context)
            else [tool for tool in tools if tool.name not in WORKER_TOOLS]
        )
        names: list[str] = [tool.name for tool in listed]
        logfire.info("tools listed {tools}", tools=names)
        return listed

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        """Refuse a worker tool to a session that declares no worker."""
        tool = context.message.name
        if tool in WORKER_TOOLS and not self._is_worker(context):
            logfire.info("worker tool refused {tool}", tool=tool)
            return ToolResult(content=f"{tool} is for workers only", is_error=True)
        return await call_next(context)

    @staticmethod
    def _is_worker[MessageT](context: MiddlewareContext[MessageT]) -> bool:
        request = context.fastmcp_context
        return request is not None and request.client_supports_extension(
            WORKER_EXTENSION
        )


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
        _ = events.event(WORK_AVAILABLE)(TaskCreated)
        _ = events.event(WORK_COMPLETED)(TaskCompleted)
        _ = events.event(WORK_FAILED)(TaskFailed)
        _ = events.event(WORK_CANCELLED)(TaskCancelled)
        endings = Endings(mcp, events, suffix)
        _ = events.source(endings.announce_endings)
        mcp.add_middleware(FollowTasks(endings))
        mcp.add_middleware(WorkersOnly())
        Instance._add_analyze_text(mcp, waiters)
        Steps.add(mcp, waiters)
        Instance._add_claim_tool(mcp, waiters)
        Instance._add_complete_tool(mcp, waiters)
        Instance._add_fail_tool(mcp, waiters)

        return mcp

    @staticmethod
    def _result_schema() -> dict[str, JsonValue]:
        schema = cast(
            "dict[str, JsonValue]",
            TaskResult.model_json_schema(mode="serialization"),
        )
        return cast("dict[str, JsonValue]", compress_schema(schema, prune_titles=True))

    @staticmethod
    def _add_analyze_text(mcp: FastMCP[None], waiters: Waiters) -> None:
        async def analyze_text(
            description: Annotated[NonEmptyStr, Field(description=SOURCE_TEXT)],
        ) -> TaskResult | ToolResult:
            """Summarize a text and extract three keywords from it.

            A worker does the work, and the call returns its result.
            """
            task_id = waiters.task_id()
            created = TaskCreated(task_id=task_id, description=description)
            if get_task_context() is not None:
                return (await waiters.wait(created, result=TaskResult))[0]
            try:
                return (await waiters.wait(created, result=TaskResult))[0]
            except ToolError as error:
                return ToolResult(content=str(error), is_error=True)

        _ = mcp.tool(
            analyze_text,
            task=TaskConfig(mode="optional"),
            output_schema=Instance._result_schema(),
            annotations=ToolAnnotations(
                read_only_hint=False, destructive_hint=False, open_world_hint=False
            ),
        )

    @staticmethod
    def _add_claim_tool(mcp: FastMCP[None], waiters: Waiters) -> None:
        def claim_work(
            task_id: Annotated[str, Field(description=TASK_ID)],
            claimant: Annotated[NonEmptyStr, Field(description=CLAIMANT)],
        ) -> TaskClaim:
            """Claim a waiting task for one worker before processing it.

            `claimant` is the worker's own id, unique to it and the same on every
            call. The claim lasts until the task ends.
            """
            return waiters.claim(task_id, claimant)

        _ = mcp.tool(
            claim_work,
            run_in_thread=False,
            annotations=ToolAnnotations(
                read_only_hint=False,
                destructive_hint=False,
                idempotent_hint=True,
                open_world_hint=False,
            ),
        )

    @staticmethod
    def _add_complete_tool(mcp: FastMCP[None], waiters: Waiters) -> None:
        def submit_result(
            task_id: Annotated[str, Field(description=TASK_ID)],
            result: Annotated[
                TaskResult | Translation, Field(description=RESULT_OUTPUT)
            ],
            claimant: Annotated[
                NonEmptyStr | None, Field(description=OPTIONAL_CLAIMANT)
            ] = None,
        ) -> ToolResult:
            """Hand a result to a waiting task."""
            return waiters.hand_back(task_id, SUBMIT_RESULT, result, claimant)

        _ = mcp.tool(
            submit_result,
            run_in_thread=False,
            annotations=ToolAnnotations(
                read_only_hint=False,
                destructive_hint=True,
                idempotent_hint=True,
                open_world_hint=False,
            ),
        )

    @staticmethod
    def _add_fail_tool(mcp: FastMCP[None], waiters: Waiters) -> None:
        def report_failure(
            task_id: Annotated[str, Field(description=TASK_ID)],
            message: Annotated[NonEmptyStr, Field(description=FAILURE_MESSAGE)],
            claimant: Annotated[
                NonEmptyStr | None, Field(description=OPTIONAL_CLAIMANT)
            ] = None,
        ) -> ToolResult:
            """Fail a waiting task with a message."""
            return waiters.hand_back(task_id, REPORT_FAILURE, message, claimant)

        _ = mcp.tool(
            report_failure,
            run_in_thread=False,
            annotations=ToolAnnotations(
                read_only_hint=False,
                destructive_hint=True,
                idempotent_hint=True,
                open_world_hint=False,
            ),
        )
