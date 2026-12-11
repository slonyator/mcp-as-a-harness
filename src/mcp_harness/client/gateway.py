"""Everything the client agent asks the MCP server about completions."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from functools import partial
from typing import Final, Literal, Protocol, final

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence
from fastmcp_tasks.client import ToolTask, call_tool_task
from fastmcp_tasks.client_models import ClientCreateTaskResult, ClientGetTaskResult
from mcp import MCPError
from mcp.types import INVALID_PARAMS
from pydantic import BaseModel, Field

from mcp_harness.contract import (
    GET_TASK,
    PROCESS_TASK,
    PROTOCOL_ERROR,
    TASK_COMPLETED,
    Loss,
    Session,
    Task,
    TaskResult,
    get_task_arguments,
    process_task_arguments,
    task_completed_from,
    task_from_result,
)

TIMEOUT_SECONDS: Final = 10.0
"""The bound of every MCP request the client agent makes."""


class Snapshot(BaseModel):
    """What the client agent knows about one Task: the GET body and a frame."""

    task_id: str
    status: Literal["working", "completed", "failed", "cancelled"]
    result: TaskResult | None = None
    error: str | None = None


DEFAULT_POLL_MS: Final = 1000
"""The pause between polls, in milliseconds, when the server advertises none."""

_INVALID_PARAMS: Final[type[MCPError]] = MCPError


class _Block(BaseModel):
    text: str = ""


class _ToolOutcome(BaseModel):
    content: list[_Block] = Field(default_factory=list[_Block])
    is_error: bool = Field(default=False, alias="isError")
    structured_content: TaskResult | None = Field(
        default=None, alias="structuredContent"
    )


class _Failure(BaseModel):
    message: str | None = None


class _Status(BaseModel):
    """A `tasks/get` answer, read into the client agent's own types."""

    task_id: str
    status: Literal["working", "input_required", "completed", "failed", "cancelled"]
    status_message: str | None = None
    poll_interval_ms: int | None = None
    result: _ToolOutcome | None = None
    error: _Failure | None = None

    @property
    def poll_seconds(self) -> float:
        return (self.poll_interval_ms or DEFAULT_POLL_MS) / 1000

    def snapshot(self) -> Snapshot:
        """Map the MCP status to the four the API knows.

        A tool result marked as an error is a failure with its sole text; a
        Docket failure carries its message in `error`, else in the status
        message.
        """
        if self.status == "completed":
            return self._completed(self.result or _ToolOutcome())
        if self.status == "failed":
            message = (
                (self.error.message if self.error is not None else None)
                or self.status_message
                or f"Task {self.task_id} failed"
            )
            return Snapshot(task_id=self.task_id, status="failed", error=message)
        return Snapshot(
            task_id=self.task_id,
            status="cancelled" if self.status == "cancelled" else "working",
        )

    def _completed(self, outcome: _ToolOutcome) -> Snapshot:
        if outcome.is_error:
            error = " ".join(block.text for block in outcome.content)
            return Snapshot(task_id=self.task_id, status="failed", error=error)
        return Snapshot(
            task_id=self.task_id,
            status="completed",
            result=outcome.structured_content,
        )


def _status_of(answer: ClientGetTaskResult) -> _Status:
    return _Status.model_validate_json(answer.model_dump_json())


def _forgot(error: Exception, task_id: str) -> bool:
    """Whether `error` is the server's answer for a Task it does not know."""
    return (
        isinstance(error, _INVALID_PARAMS)
        and error.code == INVALID_PARAMS
        and str(error) == f"Task {task_id} not found"
    )


class UnreadableError(Exception):
    """A task could not be read from the server."""


class NotFoundError(UnreadableError):
    """The server could not find the requested task."""


def _not_found(task_id: str) -> str:
    return f"task {task_id} not found"


class Occurrences(Protocol):
    """What a subscription reads: occurrences, as a closable generator."""

    def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        """Iterate the occurrences as they arrive."""
        ...


@final
class Subscription:
    """The IDs of completed tasks as they arrive.

    A subscription from `TaskServer.subscribe` ends when the MCP server is lost.
    One from `TaskServer.follow` resumes instead.
    """

    def __init__(self, occurrences: Occurrences) -> None:
        """Read the task IDs from `occurrences`."""
        self._occurrences = occurrences

    async def __aiter__(self) -> AsyncGenerator[str]:
        """Yield each task ID."""
        async with aclosing(aiter(self._occurrences)) as occurrences:
            async for occurrence in occurrences:
                yield task_completed_from(occurrence).task_id


@final
class TaskServer:
    """Completion questions answered over the MCP session."""

    def __init__[TransportT: ClientTransport](
        self, session: Session[TransportT]
    ) -> None:
        """Ask through `session`, which replaces a lost client."""
        self._started: dict[str, ClientCreateTaskResult] = {}
        self._once: Callable[
            [ClientCreateTaskResult], Awaitable[ClientGetTaskResult]
        ] = partial(self._once_on, session)
        self._poll: Callable[
            [ClientCreateTaskResult], Awaitable[ClientGetTaskResult]
        ] = partial(self._poll_on, session)
        self._get: Callable[[str], Awaitable[Task]] = partial(self._get_on, session)
        self._feed: Callable[[Loss], Awaitable[Occurrences]] = partial(
            self._feed_on, session
        )

    async def start[TransportT: ClientTransport](
        self, client: Client[TransportT], description: str
    ) -> str:
        """Start process_task as an MCP Task on `client` and return its id.

        The start is never retried and never goes through the session: the
        caller's client is the connection of the request that starts it.
        """
        task = await call_tool_task(
            client, PROCESS_TASK, process_task_arguments(description)
        )
        self._started[task.task_id] = task.create_result
        return task.task_id

    async def read(self, task_id: str) -> Snapshot:
        """Read a Task this service started, once, within `TIMEOUT_SECONDS`.

        Raises:
            NotFoundError: This service never started it, or the server forgot it.
            UnavailableError: The server could not be reached within the bound.
        """
        if task_id not in self._started:
            raise NotFoundError(_not_found(task_id))
        try:
            answer = await self._once(self._started[task_id])
        except PROTOCOL_ERROR as error:
            if _forgot(error, task_id):
                raise NotFoundError(_not_found(task_id)) from error
            raise
        return _status_of(answer).snapshot()

    async def poll(self, task_id: str) -> tuple[Snapshot, float]:
        """Read a Task this service started; also return the pause before the next.

        A lost client is replaced and the read runs once more.
        """
        status = _status_of(await self._poll(self._started[task_id]))
        return status.snapshot(), status.poll_seconds

    @classmethod
    async def _once_on[TransportT: ClientTransport](
        cls, session: Session[TransportT], created: ClientCreateTaskResult
    ) -> ClientGetTaskResult:
        return await session.once(
            partial(cls._status, created), deadline=TIMEOUT_SECONDS
        )

    @classmethod
    async def _poll_on[TransportT: ClientTransport](
        cls, session: Session[TransportT], created: ClientCreateTaskResult
    ) -> ClientGetTaskResult:
        return await session.call(partial(cls._status, created))

    @staticmethod
    async def _status[TransportT: ClientTransport](
        created: ClientCreateTaskResult, client: Client[TransportT]
    ) -> ClientGetTaskResult:
        return await ToolTask(client, PROCESS_TASK, created).status()

    async def get(self, task_id: str) -> Task:
        """Call get_task on the server."""
        try:
            return await self._get(task_id)
        except ToolError as error:
            raise NotFoundError(str(error)) from error
        except (PROTOCOL_ERROR, ValueError, RuntimeError) as error:
            raise UnreadableError(str(error)) from error

    async def subscribe(self) -> Subscription:
        """Subscribe to task.completed from the server's current position.

        The subscription ends when the server is lost.
        """
        return Subscription(await self._feed("end"))

    async def follow(self) -> Subscription:
        """Subscribe to task.completed from the server's current position.

        The subscription survives the loss of the server: it resumes from where
        the lost one stopped, trying again every interval for as long as the
        server stays away. A failure while the client is connected propagates.
        """
        return Subscription(await self._feed("retry"))

    @classmethod
    async def _get_on[TransportT: ClientTransport](
        cls, session: Session[TransportT], task_id: str
    ) -> Task:
        return await session.call(partial(cls._fetch, task_id))

    @staticmethod
    async def _feed_on[TransportT: ClientTransport](
        session: Session[TransportT], on_loss: Loss
    ) -> Occurrences:
        return await session.follow(TASK_COMPLETED, on_loss=on_loss)

    @staticmethod
    async def _fetch[TransportT: ClientTransport](
        task_id: str, client: Client[TransportT]
    ) -> Task:
        arguments = get_task_arguments(task_id)
        return task_from_result(await client.call_tool(GET_TASK, arguments))
