"""Everything the client agent asks the MCP server about its Tasks."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial
from typing import Final, Literal, final

import anyio
import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence
from fastmcp_tasks.client import ToolTask
from fastmcp_tasks.client_models import ClientCreateTaskResult, ClientGetTaskResult
from mcp import MCPError
from mcp.types import INVALID_PARAMS
from opentelemetry import context, trace
from opentelemetry.trace import SpanContext
from pydantic import BaseModel, Field, JsonValue, ValidationError

from mcp_harness.client.following import Registry, Running
from mcp_harness.contract import (
    ANALYZE_TEXT,
    PROTOCOL_ERROR,
    RETRY_INTERVAL_SECONDS,
    TRANSLATE_TEXT,
    WORK_CANCELLED,
    WORK_COMPLETED,
    WORK_FAILED,
    Payload,
    Session,
    Sleep,
    TaskCancelled,
    TaskCompleted,
    TaskFailed,
    TaskOutput,
    TaskResult,
    TaskStatus,
    Translation,
    UnavailableError,
)
from mcp_harness.contract.upstream.tasks import ToolCall

TIMEOUT_SECONDS: Final = 10.0
"""The bound of every MCP request the client agent makes."""

LOST_TASK: Final = "MCP server lost the task"
"""The error of a followed Task the server no longer knows."""

START_REFUSED: Final = "The server answered the start with an error"
"""The detail of a start the server refused or answered with an error."""

UNREACHABLE: Final = "MCP server unreachable"
"""The error of a followed Task whose server stayed away for the whole budget."""


class Snapshot(BaseModel):
    """What the client agent knows about one Task: the GET body and a frame."""

    task_id: str
    status: Literal["working", "completed", "failed", "cancelled"]
    result: TaskResult | Translation | None = None
    error: str | None = None


class Tool(BaseModel):
    """One tool the server lists: its name, what it does and what it takes."""

    name: str
    description: str | None = None
    input_schema: dict[str, JsonValue]


DEFAULT_POLL_MS: Final = 1000
"""The pause between polls, in milliseconds, when the server advertises none."""

_MCP_ERROR: Final[type[MCPError]] = MCPError
"""The MCP protocol error, as a type the strict type check can name."""


type Ending = type[TaskCompleted | TaskFailed | TaskCancelled]

ENDINGS: Final[tuple[tuple[str, Ending], ...]] = (
    (WORK_COMPLETED, TaskCompleted),
    (WORK_FAILED, TaskFailed),
    (WORK_CANCELLED, TaskCancelled),
)
"""The event types that announce a Task's end, each with its payload model."""


@final
class _Followed:
    """One followed event type: when it is active and how to read its occurrences."""

    def __init__(
        self,
        *,
        active: Callable[[], Awaitable[None]],
        occurrences: Callable[[], AsyncGenerator[EventOccurrence]],
    ) -> None:
        self.active = active
        self.occurrences = occurrences


class _Block(BaseModel):
    text: str = ""


class _ToolOutcome(TaskOutput):
    content: list[_Block] = Field(default_factory=list[_Block])


class _Called(BaseModel):
    content: list[_Block]


class _Failure(BaseModel):
    message: str | None = None


class _Status(TaskStatus[_ToolOutcome]):
    """A `tasks/get` answer, read into the client agent's own types."""

    task_id: str
    status_message: str | None = None
    poll_interval_ms: int | None = None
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
        status = self.outcome()
        if status == "completed":
            result = self.result.structured_content if self.result is not None else None
            return Snapshot(task_id=self.task_id, status=status, result=result)
        if status == "failed":
            if (error := self.tool_error) is not None:
                message = " ".join(block.text for block in error.content)
            else:
                message = (
                    (self.error.message if self.error is not None else None)
                    or self.status_message
                    or f"Task {self.task_id} failed"
                )
            return Snapshot(task_id=self.task_id, status=status, error=message)
        return Snapshot(task_id=self.task_id, status=status)


class StartRefusedError(Exception):
    """The server answered the start with an error, so no Task was started."""


class ServerError(Exception):
    """The server answered with an error of its own; its message is this one's."""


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
        self._started: dict[str, ClientCreateTaskResult] = {}
        self._waits = Registry(sleep=sleep, bound=TIMEOUT_SECONDS)
        self._follow: Callable[[str], Awaitable[_Followed]] = partial(
            self._follow_on, session
        )
        self._once: Callable[
            [ClientCreateTaskResult], Awaitable[ClientGetTaskResult]
        ] = partial(self._once_on, session)
        self._cancel: Callable[[ClientCreateTaskResult], Awaitable[None]] = partial(
            self._cancel_on, session
        )
        self._listed: Callable[[], Awaitable[list[Tool]]] = partial(
            self._listed_on, session
        )
        self._call: Callable[[str, dict[str, JsonValue]], Awaitable[str]] = partial(
            self._call_on, session
        )
        self._start: Callable[
            [str, dict[str, JsonValue]], Awaitable[ClientCreateTaskResult]
        ] = partial(self._start_on, session)
        self._poll: Callable[
            [ClientCreateTaskResult, Callable[[Exception], None]],
            Awaitable[ClientGetTaskResult],
        ] = partial(self._poll_on, session)

    async def start(self, description: str) -> str:
        """Start analyze_text as an MCP Task within `TIMEOUT_SECONDS`; return its id.

        The start is never retried: after a lost answer the Task may exist and
        is not followed.

        Raises:
            StartRefusedError: The server refused the start or answered it with
                a protocol error, so no Task exists.
            UnavailableError: The submission was lost or never answered, so
                whether the Task exists is unknown and no handle is stored.
        """
        return await self._begin(ANALYZE_TEXT, Payload.process(description))

    async def translate(self, text: str, language: str) -> str:
        """Start translate_text as an MCP Task, as `start` does; return its id.

        Raises:
            StartRefusedError: The server refused the start or answered it with
                a protocol error, so no Task exists.
            UnavailableError: The submission was lost or never answered, so
                whether the Task exists is unknown and no handle is stored.
        """
        return await self._begin(TRANSLATE_TEXT, Payload.translate(text, language))

    async def _begin(self, tool: str, arguments: dict[str, JsonValue]) -> str:
        try:
            created = await self._start(tool, arguments)
        except (ToolError, PROTOCOL_ERROR) as error:
            raise self._refused(error) from error
        self._started[created.task_id] = created
        return created.task_id

    async def tools(self) -> list[Tool]:
        """List every tool the server offers, once, within `TIMEOUT_SECONDS`.

        Raises:
            StartRefusedError: The server answered the listing with a protocol
                error, so no Task can be started.
            UnavailableError: The server could not be reached within the bound.
        """
        try:
            return await self._listed()
        except PROTOCOL_ERROR as error:
            raise self._refused(error) from error

    @staticmethod
    def _refused(error: Exception) -> StartRefusedError:
        logfire.warning("start refused", reason=str(error) or type(error).__name__)
        return StartRefusedError(START_REFUSED)

    async def call(self, name: str, arguments: dict[str, JsonValue]) -> str:
        """Call the tool `name` once, within `TIMEOUT_SECONDS`; return its text.

        The text of a tool error, and the message of a protocol error, are
        answers too.

        Raises:
            UnavailableError: The server could not be reached within the bound.
        """
        try:
            return await self._call(name, arguments)
        except PROTOCOL_ERROR as error:
            return str(error)

    async def read(self, task_id: str) -> Snapshot:
        """Read a Task this service started, once, within `TIMEOUT_SECONDS`.

        Raises:
            NotFoundError: This service never started it, or the server forgot it.
            ServerError: The server answered with an error of its own.
            UnavailableError: The server could not be reached within the bound.
        """
        if task_id not in self._started:
            raise NotFoundError(self._not_found(task_id))
        try:
            answer = await self._once(self._started[task_id])
        except PROTOCOL_ERROR as error:
            raise self._answered(error, task_id) from error
        return self._status_of(answer).snapshot()

    async def cancel(self, task_id: str) -> None:
        """Cancel a Task this service started, once, within `TIMEOUT_SECONDS`.

        A Task that already ended keeps its outcome.

        Raises:
            NotFoundError: This service never started it, or the server forgot it.
            ServerError: The server answered with an error of its own.
            UnavailableError: The server could not be reached within the bound.
        """
        if task_id not in self._started:
            raise NotFoundError(self._not_found(task_id))
        try:
            await self._cancel(self._started[task_id])
        except PROTOCOL_ERROR as error:
            raise self._answered(error, task_id) from error

    async def follow(self, task_id: str) -> Snapshot:
        """Follow a Task this service started until it has ended.

        While the Task is working, pause until the server's poll interval has
        passed or an ending event for the Task arrives, logging the type of
        the ending that ended a pause, and read it again. The event only ends
        the pause; the read decides. A lost client is replaced and the read
        repeated, logging each loss, and every successful read renews the
        budget. The server forgetting the Task ends as failed with `LOST_TASK`,
        and a server that stays away for the whole budget ends as failed with
        `UNREACHABLE`.
        """
        try:
            async with self._waits.waiting(task_id) as wait:
                status = await self._polled(task_id)
                while (snapshot := status.snapshot()).status == "working":
                    if (ending := await wait.pause(status.poll_seconds)) is not None:
                        logfire.info(
                            "task woken {task_id}",
                            task_id=task_id,
                            event_type=ending,
                        )
                    status = await self._polled(task_id)
        except NotFoundError:
            return self._given_up(task_id, LOST_TASK)
        except UnavailableError:
            return self._given_up(task_id, UNREACHABLE)
        return snapshot

    @staticmethod
    def _given_up(task_id: str, reason: str) -> Snapshot:
        logfire.warning("task given up {task_id}", task_id=task_id, reason=reason)
        return Snapshot(task_id=task_id, status="failed", error=reason)

    @asynccontextmanager
    async def listening(self) -> AsyncGenerator[None]:
        """Wake the waits of followed Tasks while the context is open.

        One reader per ending type follows it in a span of its own, linked to
        the span current now. On exit the readers are cancelled and awaited
        within `TIMEOUT_SECONDS`.
        """
        link = trace.get_current_span().get_span_context()
        scopes = [anyio.CancelScope() for _ in ENDINGS]
        readers = [
            asyncio.create_task(self._reading(event_type, parse, link, scope))
            for (event_type, parse), scope in zip(ENDINGS, scopes, strict=True)
        ]
        try:
            yield
        finally:
            for scope in scopes:
                scope.cancel()
            try:
                async with asyncio.timeout(TIMEOUT_SECONDS):
                    await Running.joined(tuple(readers))
            finally:
                for reader in readers:
                    _ = reader.cancel()
            Running.raise_failure(tuple(readers))

    async def _reading(
        self,
        event_type: str,
        parse: Ending,
        link: SpanContext,
        scope: anyio.CancelScope,
    ) -> None:
        """Follow one ending type, waking the Task each occurrence names."""
        _ = context.attach(context.Context())
        with (
            logfire.span(
                "task endings {event_type}",
                event_type=event_type,
                _links=[(link, None)],
            ),
            scope,
        ):
            announcements: list[asyncio.Task[None]] = []
            try:
                await self._listen(event_type, parse, announcements)
            finally:
                for announcing in announcements:
                    _ = announcing.cancel()
                with anyio.CancelScope(shield=True):
                    await Running.joined(tuple(announcements))

    async def _listen(
        self,
        event_type: str,
        parse: Ending,
        announcements: list[asyncio.Task[None]],
    ) -> None:
        feed: _Followed | None = None
        while True:
            try:
                feed = feed or await self._follow(event_type)
                self._announce_once(announcements, feed, event_type)
                async for occurrence in feed.occurrences():
                    self._wake(event_type, parse, occurrence)
            except UnavailableError as error:
                self._unheard(event_type, error)
                await asyncio.sleep(RETRY_INTERVAL_SECONDS)
            except PROTOCOL_ERROR as error:
                self._unheard(event_type, error)
                return

    def _announce_once(
        self,
        announcements: list[asyncio.Task[None]],
        feed: _Followed,
        event_type: str,
    ) -> None:
        if not announcements:
            announcements.append(asyncio.create_task(self._announce(feed, event_type)))

    @staticmethod
    async def _announce(feed: _Followed, event_type: str) -> None:
        await feed.active()
        logfire.info("task endings followed {event_type}", event_type=event_type)

    @staticmethod
    def _unheard(event_type: str, error: Exception) -> None:
        logfire.warning(
            "task endings unheard {event_type}",
            event_type=event_type,
            reason=str(error) or type(error).__name__,
        )

    def _wake(
        self,
        event_type: str,
        parse: Ending,
        occurrence: EventOccurrence,
    ) -> None:
        try:
            ended = parse.parse(occurrence)
        except ValidationError:
            logfire.warning(
                "task ending unreadable {event_type}", event_type=event_type
            )
            return
        self._waits.woken(ended.task_id, event_type)

    async def _polled(self, task_id: str) -> _Status:
        def lost(_error: Exception) -> None:
            logfire.warning("task connection lost {task_id}", task_id=task_id)

        try:
            answer = await self._poll(self._started[task_id], lost)
        except PROTOCOL_ERROR as error:
            raise self._answered(error, task_id) from error
        return self._status_of(answer)

    @staticmethod
    def _status_of(answer: ClientGetTaskResult) -> _Status:
        return _Status.model_validate_json(answer.model_dump_json())

    @classmethod
    def _answered(cls, error: Exception, task_id: str) -> Exception:
        if cls._forgot(error, task_id):
            return NotFoundError(cls._not_found(task_id))
        return ServerError(str(error))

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

    @staticmethod
    async def _follow_on[TransportT: ClientTransport](
        session: Session[TransportT], event_type: str
    ) -> _Followed:
        feed = await session.follow(event_type)
        return _Followed(active=feed.wait_active, occurrences=feed.__aiter__)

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
    async def _listed_on[TransportT: ClientTransport](
        cls, session: Session[TransportT]
    ) -> list[Tool]:
        return await session.once(cls._tools, deadline=TIMEOUT_SECONDS)

    @classmethod
    async def _call_on[TransportT: ClientTransport](
        cls, session: Session[TransportT], name: str, arguments: dict[str, JsonValue]
    ) -> str:
        return await session.once(
            partial(cls._called, name, arguments), deadline=TIMEOUT_SECONDS
        )

    @classmethod
    async def _start_on[TransportT: ClientTransport](
        cls,
        session: Session[TransportT],
        tool: str,
        arguments: dict[str, JsonValue],
    ) -> ClientCreateTaskResult:
        return await session.once(
            partial(cls._started_task, tool, arguments), deadline=TIMEOUT_SECONDS
        )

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
        return await ToolTask(client, ANALYZE_TEXT, created).status()

    @staticmethod
    async def _started_task[TransportT: ClientTransport](
        tool: str, arguments: dict[str, JsonValue], client: Client[TransportT]
    ) -> ClientCreateTaskResult:
        return (await ToolCall.start(client, tool, arguments)).create_result

    @staticmethod
    async def _tools[TransportT: ClientTransport](
        client: Client[TransportT],
    ) -> list[Tool]:
        return [
            Tool.model_validate_json(listed.model_dump_json(by_alias=False))
            for listed in await client.list_tools()
        ]

    @staticmethod
    async def _called[TransportT: ClientTransport](
        name: str, arguments: dict[str, JsonValue], client: Client[TransportT]
    ) -> str:
        answer = await client.call_tool(name, arguments, raise_on_error=False)
        called = _Called.model_validate(answer, from_attributes=True)
        return " ".join(block.text for block in called.content)

    @staticmethod
    async def _cancelled[TransportT: ClientTransport](
        created: ClientCreateTaskResult, client: Client[TransportT]
    ) -> None:
        await ToolTask(client, ANALYZE_TEXT, created).cancel()
