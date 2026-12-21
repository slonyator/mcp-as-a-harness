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
from pydantic import BaseModel, Field, ValidationError

from mcp_harness.contract import (
    PROCESS_TASK,
    PROTOCOL_ERROR,
    RETRY_INTERVAL_SECONDS,
    REVISE_TASK,
    TASK_CANCELLED,
    TASK_COMPLETED,
    TASK_FAILED,
    Payload,
    Session,
    Sleep,
    TaskCancelled,
    TaskCompleted,
    TaskFailed,
    TaskResult,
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
    result: TaskResult | None = None
    error: str | None = None


DEFAULT_POLL_MS: Final = 1000
"""The pause between polls, in milliseconds, when the server advertises none."""

_MCP_ERROR: Final[type[MCPError]] = MCPError
"""The MCP protocol error, as a type the strict type check can name."""


type Ending = type[TaskCompleted | TaskFailed | TaskCancelled]

ENDINGS: Final[tuple[tuple[str, Ending], ...]] = (
    (TASK_COMPLETED, TaskCompleted),
    (TASK_FAILED, TaskFailed),
    (TASK_CANCELLED, TaskCancelled),
)
"""The event types that announce a Task's end, each with its payload model."""


@final
class _Wake:
    """The wake of one followed Task and the type of the ending that set it."""

    def __init__(self) -> None:
        self.event = asyncio.Event()
        self.event_type = ""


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
        self._sleep = sleep
        self._started: dict[str, ClientCreateTaskResult] = {}
        self._wakes: dict[str, _Wake] = {}
        self._timers: set[asyncio.Task[None]] = set()
        self._follow: Callable[[str], Awaitable[_Followed]] = partial(
            self._follow_on, session
        )
        self._once: Callable[
            [ClientCreateTaskResult], Awaitable[ClientGetTaskResult]
        ] = partial(self._once_on, session)
        self._cancel: Callable[[ClientCreateTaskResult], Awaitable[None]] = partial(
            self._cancel_on, session
        )
        self._revise: Callable[[str, str], Awaitable[ClientCreateTaskResult]] = partial(
            self._revise_on, session
        )
        self._start: Callable[[str], Awaitable[ClientCreateTaskResult]] = partial(
            self._start_on, session
        )
        self._poll: Callable[
            [ClientCreateTaskResult, Callable[[Exception], None]],
            Awaitable[ClientGetTaskResult],
        ] = partial(self._poll_on, session)

    async def start(self, description: str) -> str:
        """Start process_task as an MCP Task within `TIMEOUT_SECONDS`; return its id.

        The start is never retried: after a lost answer the Task may exist and
        is not followed.

        Raises:
            StartRefusedError: The server refused the start or answered it with
                a protocol error, so no Task exists.
            UnavailableError: The submission was lost or never answered, so
                whether the Task exists is unknown and no handle is stored.
        """
        try:
            created = await self._start(description)
        except (ToolError, PROTOCOL_ERROR) as error:
            logfire.warning("start refused", reason=str(error) or type(error).__name__)
            raise StartRefusedError(START_REFUSED) from error
        self._started[created.task_id] = created
        return created.task_id

    async def revise(self, original_id: str, feedback: str) -> str:
        """Start revise_task for `original_id` once, within `TIMEOUT_SECONDS`.

        Returns the revision's id. The start is never retried: after a lost
        answer the revision may exist and runs to its end unseen.

        Raises:
            StartRefusedError: The server refused the revision or answered it
                with a protocol error, so no revision exists.
            UnavailableError: The server could not be reached within the bound.
        """
        try:
            created = await self._revise(original_id, feedback)
        except (ToolError, PROTOCOL_ERROR) as error:
            raise StartRefusedError(START_REFUSED) from error
        self._started[created.task_id] = created
        return created.task_id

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
        wake = self._wakes[task_id] = _Wake()
        try:
            status = await self._polled(task_id)
            while (snapshot := status.snapshot()).status == "working":
                if await self._paused(status.poll_seconds, wake):
                    logfire.info(
                        "task woken {task_id}",
                        task_id=task_id,
                        event_type=wake.event_type,
                    )
                    wake.event.clear()
                status = await self._polled(task_id)
        except NotFoundError:
            return self._given_up(task_id, LOST_TASK)
        except UnavailableError:
            return self._given_up(task_id, UNREACHABLE)
        finally:
            del self._wakes[task_id]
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
                    await self._joined(tuple(readers))
            finally:
                for reader in readers:
                    _ = reader.cancel()
            self._raise_failure(tuple(readers))

    async def _paused(self, seconds: float, wake: _Wake) -> bool:
        """Pause `seconds` or until `wake` is set; whether the wake ended it.

        The first of the timer and the wake to finish ends the pause. A timer
        that fails ends it with its error, and a cancel of the caller is never
        swallowed by the cleanup of the loser.
        """
        over = asyncio.Event()

        async def elapse() -> None:
            try:
                await self._sleep(seconds)
            finally:
                over.set()

        async def listen() -> None:
            try:
                _ = await wake.event.wait()
            finally:
                over.set()

        racers = (asyncio.create_task(elapse()), asyncio.create_task(listen()))
        self._own(racers)
        try:
            _ = await over.wait()
        finally:
            for racer in racers:
                _ = racer.cancel()
            async with asyncio.timeout(TIMEOUT_SECONDS):
                await self._joined(racers)
        self._raise_failure(racers)
        return wake.event.is_set()

    def _own(self, racers: tuple[asyncio.Task[None], ...]) -> None:
        """Keep `racers` alive until they end, and read the error of each."""

        def retire(racer: asyncio.Task[None]) -> None:
            self._timers.discard(racer)
            _ = racer.cancelled() or racer.exception()

        for racer in racers:
            self._timers.add(racer)
            racer.add_done_callback(retire)

    @staticmethod
    async def _joined(racers: tuple[asyncio.Task[None], ...]) -> None:
        pending = set(racers)
        gone = asyncio.Event()

        def leave(racer: asyncio.Task[None]) -> None:
            pending.discard(racer)
            if not pending:
                gone.set()

        for racer in racers:
            racer.add_done_callback(leave)
        if not pending:
            gone.set()
        _ = await gone.wait()

    @staticmethod
    def _raise_failure(racers: tuple[asyncio.Task[None], ...]) -> None:
        for racer in racers:
            if not racer.cancelled() and (failure := racer.exception()) is not None:
                raise failure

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
                    await self._joined(tuple(announcements))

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
        wake = self._wakes.get(ended.task_id)
        if wake is not None:
            wake.event_type = event_type
            wake.event.set()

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
    async def _revise_on[TransportT: ClientTransport](
        cls, session: Session[TransportT], original_id: str, feedback: str
    ) -> ClientCreateTaskResult:
        return await session.once(
            partial(cls._revised, original_id, feedback), deadline=TIMEOUT_SECONDS
        )

    @classmethod
    async def _start_on[TransportT: ClientTransport](
        cls, session: Session[TransportT], description: str
    ) -> ClientCreateTaskResult:
        return await session.once(
            partial(cls._started_task, description), deadline=TIMEOUT_SECONDS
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
        return await ToolTask(client, PROCESS_TASK, created).status()

    @staticmethod
    async def _started_task[TransportT: ClientTransport](
        description: str, client: Client[TransportT]
    ) -> ClientCreateTaskResult:
        task = await ToolCall.start(client, PROCESS_TASK, Payload.process(description))
        return task.create_result

    @staticmethod
    async def _revised[TransportT: ClientTransport](
        original_id: str, feedback: str, client: Client[TransportT]
    ) -> ClientCreateTaskResult:
        arguments = Payload.revise(original_id, feedback)
        task = await ToolCall.start(client, REVISE_TASK, arguments)
        return task.create_result

    @staticmethod
    async def _cancelled[TransportT: ClientTransport](
        created: ClientCreateTaskResult, client: Client[TransportT]
    ) -> None:
        await ToolTask(client, PROCESS_TASK, created).cancel()
