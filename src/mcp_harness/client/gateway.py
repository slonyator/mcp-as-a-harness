"""Everything the client agent asks the MCP server about its Tasks."""

import asyncio
from collections.abc import Awaitable, Callable
from functools import partial
from typing import Final, Literal, final

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_tasks.client import ToolTask
from fastmcp_tasks.client_models import ClientCreateTaskResult, ClientGetTaskResult
from mcp import MCPError
from mcp.types import INVALID_PARAMS
from pydantic import BaseModel, Field

from mcp_harness.contract import (
    PROCESS_TASK,
    PROTOCOL_ERROR,
    Payload,
    Session,
    Sleep,
    TaskResult,
    UnavailableError,
)
from mcp_harness.contract.upstream.tasks import ToolCall

TIMEOUT_SECONDS: Final = 10.0
"""The bound of every MCP request the client agent makes."""

LOST_TASK: Final = "MCP server lost the task"
"""The error of a followed Task the server no longer knows."""

UNREACHABLE: Final = "MCP server unreachable"
"""The error of a followed Task whose server stayed away for the whole budget."""


class Snapshot(BaseModel):
    """What the client agent knows about one Task: the GET body and a frame."""

    task_id: str
    status: Literal["working", "completed", "failed", "cancelled"]
    result: TaskResult | None = None
    error: str | None = None


DEFAULT_POLL_MS: Final = 1000
"""The pause between polls, in milliseconds, when the server advertises none."""

_MCP_ERROR: Final[type[MCPError]] = MCPError
"""The MCP protocol error, as a type the strict type check can name."""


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


class NotFoundError(Exception):
    """The service has no such task: never started here, or forgotten by the server."""


@final
class TaskServer:
    """Everything the client agent asks the MCP server about its Tasks."""

    def __init__[TransportT: ClientTransport](
        self, session: Session[TransportT], *, sleep: Sleep = asyncio.sleep
    ) -> None:
        """Ask through `session`, which replaces a lost client.

        `sleep` is the pause between the polls of a followed Task.
        """
        self._sleep = sleep
        self._started: dict[str, ClientCreateTaskResult] = {}
        self._once: Callable[
            [ClientCreateTaskResult], Awaitable[ClientGetTaskResult]
        ] = partial(self._once_on, session)
        self._cancel: Callable[[ClientCreateTaskResult], Awaitable[None]] = partial(
            self._cancel_on, session
        )
        self._poll: Callable[
            [ClientCreateTaskResult, Callable[[Exception], None]],
            Awaitable[ClientGetTaskResult],
        ] = partial(self._poll_on, session)

    async def start[TransportT: ClientTransport](
        self, client: Client[TransportT], description: str
    ) -> str:
        """Start process_task as an MCP Task on `client` and return its id.

        The start is never retried and never goes through the session: the
        caller's client is the connection of the request that starts it.

        Raises:
            UnavailableError: The submission was lost or never answered, so
                whether the Task exists is unknown and no handle is stored.
        """
        try:
            task = await ToolCall.start(
                client, PROCESS_TASK, Payload.process(description)
            )
        except Exception as error:
            if not client.is_connected() or Session.lost(error):
                raise UnavailableError from error
            raise
        self._started[task.task_id] = task.create_result
        return task.task_id

    async def read(self, task_id: str) -> Snapshot:
        """Read a Task this service started, once, within `TIMEOUT_SECONDS`.

        Raises:
            NotFoundError: This service never started it, or the server forgot it.
            UnavailableError: The server could not be reached within the bound.
        """
        if task_id not in self._started:
            raise NotFoundError(self._not_found(task_id))
        try:
            answer = await self._once(self._started[task_id])
        except PROTOCOL_ERROR as error:
            if self._forgot(error, task_id):
                raise NotFoundError(self._not_found(task_id)) from error
            raise
        return self._status_of(answer).snapshot()

    async def cancel(self, task_id: str) -> None:
        """Cancel a Task this service started, once, within `TIMEOUT_SECONDS`.

        A Task that already ended keeps its outcome.

        Raises:
            NotFoundError: This service never started it, or the server forgot it.
            UnavailableError: The server could not be reached within the bound.
        """
        if task_id not in self._started:
            raise NotFoundError(self._not_found(task_id))
        try:
            await self._cancel(self._started[task_id])
        except PROTOCOL_ERROR as error:
            if self._forgot(error, task_id):
                raise NotFoundError(self._not_found(task_id)) from error
            raise

    async def follow(
        self, task_id: str, *, lost: Callable[[Exception], None]
    ) -> Snapshot:
        """Follow a Task this service started until it has ended.

        While the Task is working, pause the server's poll interval and read it
        again. A lost client is replaced and the read repeated, `lost` hearing
        of each loss, and every successful read renews the budget. The server
        forgetting the Task ends as failed with `LOST_TASK`, and a server that
        stays away for the whole budget ends as failed with `UNREACHABLE`.
        """
        try:
            status = await self._polled(task_id, lost)
            while (snapshot := status.snapshot()).status == "working":
                await self._sleep(status.poll_seconds)
                status = await self._polled(task_id, lost)
        except NotFoundError:
            return Snapshot(task_id=task_id, status="failed", error=LOST_TASK)
        except UnavailableError:
            return Snapshot(task_id=task_id, status="failed", error=UNREACHABLE)
        return snapshot

    async def _polled(self, task_id: str, lost: Callable[[Exception], None]) -> _Status:
        try:
            answer = await self._poll(self._started[task_id], lost)
        except PROTOCOL_ERROR as error:
            if self._forgot(error, task_id):
                raise NotFoundError(self._not_found(task_id)) from error
            raise
        return self._status_of(answer)

    @staticmethod
    def _status_of(answer: ClientGetTaskResult) -> _Status:
        return _Status.model_validate_json(answer.model_dump_json())

    @staticmethod
    def _forgot(error: Exception, task_id: str) -> bool:
        """Whether `error` is the server's answer for a Task it does not know."""
        return (
            isinstance(error, _MCP_ERROR)
            and error.code == INVALID_PARAMS
            and str(error) == f"Task {task_id} not found"
        )

    @staticmethod
    def _not_found(task_id: str) -> str:
        return f"task {task_id} not found"

    @classmethod
    async def _once_on[TransportT: ClientTransport](
        cls, session: Session[TransportT], created: ClientCreateTaskResult
    ) -> ClientGetTaskResult:
        return await session.once(
            partial(cls._status, created), deadline=TIMEOUT_SECONDS
        )

    @classmethod
    async def _cancel_on[TransportT: ClientTransport](
        cls, session: Session[TransportT], created: ClientCreateTaskResult
    ) -> None:
        await session.once(partial(cls._cancelled, created), deadline=TIMEOUT_SECONDS)

    @classmethod
    async def _poll_on[TransportT: ClientTransport](
        cls,
        session: Session[TransportT],
        created: ClientCreateTaskResult,
        lost: Callable[[Exception], None],
    ) -> ClientGetTaskResult:
        return await session.repeat(partial(cls._status, created), lost=lost)

    @staticmethod
    async def _status[TransportT: ClientTransport](
        created: ClientCreateTaskResult, client: Client[TransportT]
    ) -> ClientGetTaskResult:
        return await ToolTask(client, PROCESS_TASK, created).status()

    @staticmethod
    async def _cancelled[TransportT: ClientTransport](
        created: ClientCreateTaskResult, client: Client[TransportT]
    ) -> None:
        await ToolTask(client, PROCESS_TASK, created).cancel()
