"""Helpers that run analyze_text as an MCP Task and read how it ended."""

import asyncio
import json
import logging
from collections import defaultdict
from collections.abc import AsyncGenerator, Awaitable, Iterable, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime
from functools import partial
from typing import ClassVar, Final, final, override

import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.client import CallToolResult
from fastmcp.client.transports import (
    ClientTransport,
    FastMCPTransport,
    StreamableHttpTransport,
)
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from fastmcp_events import EventOccurrence, EventsClientExtension, EventsExtension
from fastmcp_tasks.client import ToolTask
from fastmcp_tasks.client_models import ClientCreateTaskResult, ClientGetTaskResult
from fastmcp_tasks.handlers import tasks_get
from fastmcp_tasks.models import CreateTaskResult
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp.types import INVALID_PARAMS, CallToolRequestParams
from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter

from mcp_harness import telemetry
from mcp_harness.client.gateway import TaskServer
from mcp_harness.contract import (
    ANALYZE_TEXT,
    CLAIM_WORK,
    REPORT_FAILURE,
    SUBMIT_RESULT,
    TRANSLATE_TEXT,
    WORK_AVAILABLE,
    WORK_CANCELLED,
    WORK_COMPLETED,
    WORK_FAILED,
    Feed,
    Payload,
    Session,
    TaskCancelled,
    TaskClaim,
    TaskCompleted,
    TaskCreated,
    TaskFailed,
    TaskResult,
    Translation,
    UnavailableError,
    WorkerRole,
)
from mcp_harness.contract.upstream.tasks import ToolCall
from mcp_harness.mcp_server import Instance
from tests.conftest import (
    EVENT_TIMEOUT,
    connect,
    tolerate_unclosed_push_stream,
)
from tests.support.client import LOG_POLL_SECONDS, logged_task_ids
from tests.support.http_server import RestartableMcpServer

RESULT = TaskResult(summary="One sentence.", keywords=["a", "b", "c"])
TEXT = "Some text."
REQUESTER_TOOLS: Final = ["analyze_text", "translate_text"]
"""The tools the server lists to a session that declares no worker, in order."""
LISTED_TOOLS: Final = [
    *REQUESTER_TOOLS,
    "claim_work",
    "submit_result",
    "report_failure",
]
"""The tools the server lists to a worker session, in order."""
TOOL_NAMES: Final = frozenset(LISTED_TOOLS)


class Block(BaseModel):
    text: str


class Outcome(BaseModel):
    """The tool result a finished Task carries."""

    model_config: ClassVar[ConfigDict] = ConfigDict(populate_by_name=True)

    content: list[Block]
    is_error: bool = Field(default=False, alias="isError")
    structured_content: TaskResult | Translation | None = Field(
        default=None, alias="structuredContent"
    )

    @property
    def text(self) -> str:
        """The text of the sole content block."""
        [block] = self.content
        return block.text


class _Finished(BaseModel):
    result: Outcome


class _Content(BaseModel):
    content: list[Block]


class _Claimed(BaseModel):
    structured_content: TaskClaim


class _Processed(BaseModel):
    structured_content: TaskResult


class _Translated(BaseModel):
    structured_content: Translation


_TOOL_RESULT: Final = TypeAdapter(CallToolResult)


async def start_task[TransportT: ClientTransport](
    client: Client[TransportT], description: str = TEXT
) -> ToolTask:
    """Start analyze_text as an MCP Task and return its handle."""
    return await ToolCall.start(client, ANALYZE_TEXT, Payload.process(description))


LANGUAGE: Final = "German"
DRAFT: Final = Translation(translation="Etwas Text")
PROOFREAD: Final = Translation(translation="Ein Text.")


async def start_translation[TransportT: ClientTransport](
    client: Client[TransportT], text: str = TEXT, language: str = LANGUAGE
) -> ToolTask:
    """Start translate_text as an MCP Task and return its handle."""
    return await ToolCall.start(
        client, TRANSLATE_TEXT, Payload.translate(text, language)
    )


async def plain_call(
    server: FastMCP[None], tool: str, arguments: dict[str, JsonValue]
) -> CallToolResult:
    """Call `tool` without a Task on a client of its own; an error is a result."""
    plain = Client(FastMCPTransport(server), mode="legacy")
    async with plain:
        return await asyncio.wait_for(
            plain.call_tool(tool, arguments, raise_on_error=False), EVENT_TIMEOUT
        )


SENTINEL: Final = "Sentinel."
STREAM_ENDED: Final = telemetry.Outcome(
    method="events/stream", message="SSE stream ended without a response"
)
type HttpClient = Client[StreamableHttpTransport]


@final
class Heard:
    """The created occurrences one listener received, in order."""

    def __init__(self) -> None:
        self.occurrences: list[EventOccurrence] = []
        self.arrived = asyncio.Condition()
        self.stopping = False

    async def read(self, feed: Feed[StreamableHttpTransport]) -> None:
        """Keep every occurrence of `feed`; only the server's shutdown may end it."""
        try:
            async for occurrence in feed:
                async with self.arrived:
                    self.occurrences.append(occurrence)
                    self.arrived.notify_all()
        except UnavailableError:
            if not self.stopping:
                raise

    async def wait_for(self, count: int) -> list[EventOccurrence]:
        """Wait until `count` occurrences arrived and return them."""
        async with asyncio.timeout(EVENT_TIMEOUT), self.arrived:
            await settled(self.arrived.wait_for(lambda: len(self.occurrences) >= count))
        return list(self.occurrences)


@asynccontextmanager
async def served(server: FastMCP[None]) -> AsyncGenerator[tuple[HttpClient, Heard]]:
    """Serve `server` over HTTP with a listener on work.available kept open.

    The test body runs against a worker client of the server. On exit the server stops,
    which ends the listener's stream the way a shutdown does, and the reader of
    that stream is awaited within the event timeout.
    """
    heard = Heard()
    mcp = RestartableMcpServer()
    await mcp.start(server.http_app(path="/mcp"))
    try:
        with (
            telemetry.ExpectedOutcomes((STREAM_ENDED,)),
            tolerate_unclosed_push_stream(),
        ):
            async with AsyncExitStack() as stack:
                async with asyncio.timeout(EVENT_TIMEOUT):
                    hearing = await stack.enter_async_context(
                        Session(
                            partial(Session.http, mcp.url, EventsClientExtension()),
                            attempts=1,
                        )
                    )
                    feed = await hearing.follow(WORK_AVAILABLE)
                reader = asyncio.create_task(heard.read(feed))
                activation = asyncio.create_task(feed.wait_active())
                try:
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        await settled(
                            asyncio.wait(
                                {reader, activation},
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                        )
                    if reader.done():
                        await reader
                        msg = "the listener ended before it was active"
                        raise AssertionError(msg)
                    await activation
                    async with Session.http(
                        mcp.url, WorkerRole(), timeout=EVENT_TIMEOUT
                    ) as client:
                        yield client, heard
                    if reader.done():
                        await reader
                        msg = "the listener ended before the server stopped"
                        raise AssertionError(msg)
                    heard.stopping = True
                    await mcp.stop()
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        await reader
                finally:
                    _ = reader.cancel()
                    _ = activation.cancel()
                    await settled(asyncio.wait({reader, activation}))
    finally:
        await mcp.stop()


async def drain_with_sentinel(
    client: HttpClient, capfire: CaptureLogfire, heard: Heard
) -> list[str]:
    """Start a sentinel Task and return the created ids announced before it.

    Every announced payload must be a valid created event for its own id, and
    the sentinel's must carry the sentinel's description.
    """
    sentinel = await start_task(client, SENTINEL)
    await hand_back_when_waiting(client, capfire, sentinel.task_id)
    async with asyncio.timeout(EVENT_TIMEOUT), heard.arrived:
        await settled(
            heard.arrived.wait_for(
                lambda: any(o.event_id == sentinel.task_id for o in heard.occurrences)
            )
        )
    created = [(o.event_id, TaskCreated.parse(o)) for o in heard.occurrences]
    assert all(event_id == payload.task_id for event_id, payload in created)
    ids = [event_id for event_id, _ in created]
    [announced] = [p for event_id, p in created if event_id == sentinel.task_id]
    assert announced.description == SENTINEL
    return ids[: ids.index(sentinel.task_id)]


async def hand_back[TransportT: ClientTransport](
    client: Client[TransportT],
    task_id: str,
    result: TaskResult | Translation = RESULT,
    *,
    claimant: str | None = None,
) -> CallToolResult:
    """Call submit_result, returning a tool error result instead of raising."""
    return await client.call_tool(
        SUBMIT_RESULT,
        Payload.complete(task_id, result, claimant),
        raise_on_error=False,
    )


async def hand_back_when_waiting[TransportT: ClientTransport](
    client: Client[TransportT],
    capfire: CaptureLogfire,
    task_id: str,
    result: TaskResult | Translation = RESULT,
    *,
    claimant: str | None = None,
) -> None:
    """Hand a result back once the Task is created; it must be accepted."""
    await wait_created(capfire, task_id)
    accepted = await hand_back(client, task_id, result, claimant=claimant)
    assert not accepted.is_error


async def hand_back_failure_when_waiting[TransportT: ClientTransport](
    client: Client[TransportT], capfire: CaptureLogfire, task_id: str, message: str
) -> None:
    """Hand a failure back once the Task is created; it must be accepted."""
    await wait_created(capfire, task_id)
    accepted = await hand_back_failure(client, task_id, message)
    assert not accepted.is_error


async def work_off[TransportT: ClientTransport](
    worker: Client[TransportT], occurrences: Sequence[EventOccurrence]
) -> None:
    """Claim each created occurrence as one worker and hand the result back."""
    for occurrence in occurrences:
        granted = await claim(worker, occurrence.event_id, "worker")
        accepted = await hand_back(worker, occurrence.event_id, claimant="worker")
        assert (granted, accepted.is_error) == ("granted", False)


async def wait_created(capfire: CaptureLogfire, task_id: str) -> None:
    """Wait until the server has logged `task created {task_id}`."""
    for _ in range(int(EVENT_TIMEOUT / LOG_POLL_SECONDS)):
        if task_id in logged_task_ids(capfire, CREATED):
            return
        await asyncio.sleep(LOG_POLL_SECONDS)
    msg = f"the server never logged {CREATED!r} for {task_id}"
    raise AssertionError(msg)


async def hand_back_failure[TransportT: ClientTransport](
    client: Client[TransportT],
    task_id: str,
    message: str,
    *,
    claimant: str | None = None,
) -> CallToolResult:
    """Call report_failure, returning a tool error result instead of raising."""
    return await client.call_tool(
        REPORT_FAILURE, Payload.fail(task_id, message, claimant), raise_on_error=False
    )


async def settled[ResultT](awaitable: Awaitable[ResultT]) -> None:
    """Wait for an awaitable and drop its result, bounded by the event timeout."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        _ = await awaitable


async def ended(task: ToolTask) -> ClientGetTaskResult:
    """Wait until the Task reaches a terminal status."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await task.wait()


def outcome_of(final: ClientGetTaskResult) -> Outcome:
    """Read the tool result a completed Task carries."""
    raw = final.model_dump_json(include={"result"})
    return _Finished.model_validate_json(raw).result


def text_of(result: CallToolResult) -> str:
    """The text of the sole content block of a tool result."""
    raw = _TOOL_RESULT.dump_json(result, include={"content"})
    [block] = _Content.model_validate_json(raw).content
    return block.text


def result_of(called: CallToolResult) -> TaskResult:
    """The TaskResult a plain analyze_text call returned."""
    raw = _TOOL_RESULT.dump_json(called, include={"structured_content"})
    return _Processed.model_validate_json(raw).structured_content


def translation_of(called: CallToolResult) -> Translation:
    """The Translation a plain translate_text call returned."""
    raw = _TOOL_RESULT.dump_json(called, include={"structured_content"})
    return _Translated.model_validate_json(raw).structured_content


async def claim[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str, claimant: str
) -> str:
    """Call claim_work and return the outcome it answers."""
    result = await client.call_tool(CLAIM_WORK, Payload.claim(task_id, claimant))
    raw = _TOOL_RESULT.dump_json(result, include={"structured_content"})
    return _Claimed.model_validate_json(raw).structured_content.outcome


def known_by_id[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str
) -> ToolTask:
    """A handle on an analyze_text Task by its id alone, as another client has it."""
    fields = {
        "taskId": task_id,
        "status": "working",
        "createdAt": "",
        "lastUpdatedAt": "",
        "resultType": "task",
    }
    created = ClientCreateTaskResult.model_validate_json(json.dumps(fields))
    return ToolTask(client, ANALYZE_TEXT, created)


async def cancel_task[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str
) -> None:
    """Cancel an analyze_text Task by its id alone, as another client would."""
    await known_by_id(client, task_id).cancel()


CREATED: Final = "task created {task_id}"


@final
class CreatedTasks(Middleware):
    """Record the id of every Task a tool call creates, before its caller has it."""

    def __init__(self) -> None:
        self.ids: list[str] = []

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        result = await call_next(context)
        created: ToolResult | CreateTaskResult = result
        if isinstance(created, CreateTaskResult):
            self.ids.append(created.task_id)
        return result


@asynccontextmanager
async def ending_tasks(server: FastMCP[None]) -> AsyncGenerator[None]:
    """Keep an observer connected; on exit cancel every Task the server created.

    A server whose last client leaves waits for the bodies of its running Tasks,
    so a test that never hands a Task back would sit through the result timeout.
    The observer outlives the code under test, so ending the Tasks proves nothing
    less than leaving them running did. Only Tasks created inside the context
    are cancelled, including those whose bodies have not started yet.
    """
    created = CreatedTasks()
    server.add_middleware(created)
    async with connect(server) as observer:
        yield
        for task_id in created.ids:
            await cancel_task(observer, task_id)


@final
class RejectTaskReads(Middleware):
    """Answer every `method` with an invalid-params error of its own once armed."""

    def __init__(self, method: str = "tasks/get") -> None:
        self.method = method
        self.armed = False

    @override
    async def on_message[MessageT, ResultT](
        self,
        context: MiddlewareContext[MessageT],
        call_next: CallNext[MessageT, ResultT],
    ) -> ResultT:
        if self.armed and context.method == self.method:
            raise MCPError(INVALID_PARAMS, "bad params for test")
        return await call_next(context)


ENDING_TYPES: Final[dict[type[TaskCompleted | TaskFailed | TaskCancelled], str]] = {
    TaskCompleted: WORK_COMPLETED,
    TaskFailed: WORK_FAILED,
    TaskCancelled: WORK_CANCELLED,
}


class RecordedEnding(BaseModel):
    """One ending the server emitted, with the Task's status at that moment."""

    event_type: str
    data: dict[str, JsonValue]
    event_id: str | None
    status: str
    is_error: bool | None


class _StatusResult(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(populate_by_name=True)

    is_error: bool = Field(default=False, alias="isError")


class _StatusRead(BaseModel):
    model_config: ClassVar[ConfigDict] = ConfigDict(populate_by_name=True)

    status: str
    result: _StatusResult | None = None


_DATA: Final = TypeAdapter(dict[str, JsonValue])


@final
class EndingRecorder:
    """Record every ending the server emits, by Task, before it is forwarded."""

    def __init__(self) -> None:
        self.records: defaultdict[str, list[RecordedEnding]] = defaultdict(list)
        self._arrived = asyncio.Condition()
        self._server: FastMCP[None] | None = None

    def extension(self) -> type[EventsExtension]:
        """An events extension that records each ending on entry to `emit`."""
        recorder = self

        @final
        class RecordingEvents(EventsExtension):
            @override
            async def emit(
                self,
                payload: BaseModel,
                *,
                event_id: str | None = None,
                timestamp: datetime | None = None,
                meta: dict[str, JsonValue] | None = None,
            ) -> None:
                if isinstance(payload, (TaskCompleted, TaskFailed, TaskCancelled)):
                    await recorder.record(payload, event_id)
                await super().emit(
                    payload, event_id=event_id, timestamp=timestamp, meta=meta
                )

        return RecordingEvents

    def bind(self, server: FastMCP[None]) -> None:
        """Read Task statuses from this server."""
        self._server = server

    async def record(
        self,
        payload: TaskCompleted | TaskFailed | TaskCancelled,
        event_id: str | None,
    ) -> None:
        """Read the Task's status now and keep it with the emitted ending."""
        if self._server is None:
            msg = "the recorder is not bound to a server"
            raise RuntimeError(msg)
        got = await tasks_get(self._server, payload.task_id)
        read = _StatusRead.model_validate_json(got.model_dump_json())
        ending = RecordedEnding(
            event_type=ENDING_TYPES[type(payload)],
            data=_DATA.validate_json(payload.model_dump_json()),
            event_id=event_id,
            status=read.status,
            is_error=None if read.result is None else read.result.is_error,
        )
        async with self._arrived:
            self.records[payload.task_id].append(ending)
            self._arrived.notify_all()

    async def wait_for(self, task_ids: Iterable[str]) -> None:
        """Wait until every Task has at least one recorded ending."""
        wanted = list(task_ids)
        async with asyncio.timeout(EVENT_TIMEOUT), self._arrived:
            await settled(
                self._arrived.wait_for(
                    lambda: all(self.records[task_id] for task_id in wanted)
                )
            )


def recording_server(
    monkeypatch: pytest.MonkeyPatch, result_timeout_seconds: float = EVENT_TIMEOUT
) -> tuple[EndingRecorder, FastMCP[None]]:
    """Build a server whose events extension records every ending it emits."""
    recorder = EndingRecorder()
    monkeypatch.setattr(
        "mcp_harness.mcp_server.server.EventsExtension", recorder.extension()
    )
    server = Instance.create(result_timeout_seconds=result_timeout_seconds)
    recorder.bind(server)
    return recorder, server


def conflicting_docket_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FASTMCP_DOCKET_URL", "redis://127.0.0.1:1/0")
    monkeypatch.setenv("FASTMCP_DOCKET_NAME", "shared")
    monkeypatch.setenv("FASTMCP_DOCKET_CONCURRENCY", "1")
    monkeypatch.setenv("FASTMCP_DOCKET_EXECUTION_TTL", "PT1S")
    monkeypatch.setenv("FASTMCP_DOCKET_REDELIVERY_TIMEOUT", "PT1S")
    monkeypatch.setenv("FASTMCP_DOCKET_PARENT_TASK_SPANS", "false")


def only_ending(recorder: EndingRecorder, task_id: str) -> RecordedEnding:
    [announced] = recorder.records[task_id]
    return announced


def expected_ending(
    task_id: str, event_type: str, status: str, *, is_error: bool | None
) -> RecordedEnding:
    return RecordedEnding(
        event_type=event_type,
        data={"task_id": task_id},
        event_id=f"{task_id}:ended",
        status=status,
        is_error=is_error,
    )


SHUTDOWN_SEQUENCE: Final[list[tuple[str, str, type[BaseException] | None]]] = [
    (
        "uvicorn.error",
        "Cancel 1 running task(s), timeout graceful shutdown exceeded",
        None,
    ),
    ("uvicorn.error", "Exception in ASGI application\n", asyncio.CancelledError),
]


def unexpected_shutdown_errors(records: Sequence[logging.LogRecord]) -> list[str]:
    """The error records that are not one forced stop's expected sequence."""
    errors = [
        (
            record.name,
            record.getMessage(),
            record.exc_info[0] if isinstance(record.exc_info, tuple) else None,
        )
        for record in records
        if record.levelno >= logging.ERROR
    ]
    return [
        f"{name}: {message!r} {raised}"
        for index, (name, message, raised) in enumerate(errors)
        if errors[index]
        != (SHUTDOWN_SEQUENCE[index] if index < len(SHUTDOWN_SEQUENCE) else None)
    ]


def error_logs(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.ERROR
    ]


@asynccontextmanager
async def rejected_task(
    *, method: str = "tasks/get", attempts: int = 1
) -> AsyncGenerator[tuple[TaskServer, str, RejectTaskReads]]:
    """A waiting Task, started through a `TaskServer`, whose `method` is now refused.

    Every `method` request gets invalid params until the rejection is disarmed.
    """
    mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
    rejecting = RejectTaskReads(method)
    mcp.add_middleware(rejecting)
    async with (
        Session(lambda: connect(mcp), attempts=attempts) as session,
        connect(mcp),
        ending_tasks(mcp),
    ):
        server = TaskServer(session)
        task_id = await server.start(TEXT)
        rejecting.armed = True
        yield server, task_id, rejecting
