"""Client-agent test support: a scripted model, a worker and telemetry checks."""

import asyncio
from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    Generator,
    Mapping,
    Sequence,
)
from contextlib import (
    AbstractContextManager,
    ExitStack,
    asynccontextmanager,
    contextmanager,
)
from typing import Final, Protocol, final

import logfire
import pytest
from fastapi import FastAPI
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from logfire import Logfire
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue
from pydantic import JsonValue, TypeAdapter
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client import dependencies
from mcp_harness.contract import (
    ANALYZE_TEXT,
    WORK_AVAILABLE,
    Payload,
    Probe,
    TaskResult,
    UnavailableError,
)
from mcp_harness.contract.upstream.tasks import ToolCall
from tests.conftest import EVENT_TIMEOUT, listen
from tests.spans import finished, logs, span_context

ENDING_TYPES: Final = ("work.completed", "work.failed", "work.cancelled")
ENDINGS: Final = len(ENDING_TYPES)
REOPEN_POLL: Final = 0.05
ENDINGS_SPAN: Final = "task endings {event_type}"
WAIT_SPAN: Final = "task wait {task_id}"
LOST: Final = "MCP connection lost"
REOPENED: Final = "MCP connection reopened"
INFO: Final = 9
WARN: Final = 13
LOG_POLL_SECONDS: Final = 0.01
RESULT: Final = TaskResult(summary="Done.", keywords=["one", "two", "three"])
REQUEST_SPAN: Final = "GET /events"
INSTRUMENTATION: Final = "opentelemetry.instrumentation.fastapi"
RESPONSE = TypeAdapter(ModelResponse)


class Instrument(Protocol):
    """`logfire.instrument_fastapi` as far as the tests call it."""

    def __call__(
        self, app: FastAPI, *, excluded_urls: str | None = None
    ) -> AbstractContextManager[None]: ...


async def created_task_id[TransportT: ClientTransport](
    client: Client[TransportT], description: str
) -> str:
    """Start a Task; return its id once the server has emitted `work.available`.

    The Task stays waiting, so a server that is stopped between tests ends it.
    """
    received = await listen(client, WORK_AVAILABLE)
    task = await ToolCall.start(client, ANALYZE_TEXT, Payload.process(description))
    [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
    assert occurrence.event_id == task.task_id
    return task.task_id


async def wait_for_logs(capfire: CaptureLogfire, template: str, count: int) -> None:
    """Wait until `count` logs with `template` have been captured."""
    for _ in range(int(EVENT_TIMEOUT / LOG_POLL_SECONDS)):
        if len(logs(capfire, template)) >= count:
            return
        await asyncio.sleep(LOG_POLL_SECONDS)
    msg = f"fewer than {count} logs {template!r} were captured"
    raise AssertionError(msg)


def logged_task_ids(capfire: CaptureLogfire, template: str) -> list[str]:
    """The `task_id` of every captured log with `template`, in order."""
    return [
        str(log.attributes["task_id"])
        for log in logs(capfire, template)
        if log.attributes is not None
    ]


def request_spans(
    capfire: CaptureLogfire, name: str = REQUEST_SPAN
) -> list[ReadableSpan]:
    """The exported, finished request spans called `name`, `GET /events` by default."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name == name
        and span.instrumentation_scope is not None
        and (span.instrumentation_scope.name == INSTRUMENTATION)
        and (span.attributes is not None)
        and (span.attributes.get("logfire.span_type") == "span")
    ]


@contextmanager
def instrumentation_undone(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    """Undo, on exit, every `logfire.instrument_fastapi` call made inside.

    Instrumenting also suppresses the `fastapi` scope for the rest of the
    process, which would silence the spans FastAPI makes itself in every later
    test, so no scope is suppressed inside.
    """
    instrument: Instrument = logfire.instrument_fastapi
    with ExitStack() as undo:

        def instrument_and_undo(
            app: FastAPI, excluded_urls: str | None = None
        ) -> AbstractContextManager[None]:
            instrumentation = instrument(app, excluded_urls=excluded_urls)
            _ = undo.enter_context(instrumentation)
            return instrumentation

        def keep_scopes(self: Logfire, *scopes: str) -> None:
            del self, scopes

        monkeypatch.setattr("logfire.instrument_fastapi", instrument_and_undo)
        monkeypatch.setattr(Logfire, "suppress_scopes", keep_scopes)
        yield


def connection_logs(
    capfire: CaptureLogfire,
) -> list[tuple[str, AttributeValue, AttributeValue | None]]:
    """The session's connection logs: message, level number and `attempt`."""
    return [
        (
            span.name,
            span.attributes["logfire.level_num"],
            span.attributes.get("attempt"),
        )
        for span in capfire.exporter.exported_spans
        if span.name in {LOST, REOPENED} and span.attributes is not None
    ]


def waits_connection_logs(
    capfire: CaptureLogfire,
) -> list[tuple[str, AttributeValue, AttributeValue | None]]:
    """The connection logs outside the traces of the `task endings` readers."""
    readers = {
        span_context(span).trace_id
        for span in capfire.exporter.exported_spans
        if span.name == ENDINGS_SPAN
    }
    return [
        (
            span.name,
            span.attributes["logfire.level_num"],
            span.attributes.get("attempt"),
        )
        for span in capfire.exporter.exported_spans
        if span.name in {LOST, REOPENED}
        and span.attributes is not None
        and span_context(span).trace_id not in readers
    ]


def tool_calls(
    tool_name: str, arguments: Sequence[Mapping[str, JsonValue]]
) -> ModelResponse:
    """One response with a call of `tool_name` for each of `arguments`."""
    parts: list[JsonValue] = [
        {"part_kind": "tool-call", "tool_name": tool_name, "args": dict(each)}
        for each in arguments
    ]
    response: dict[str, JsonValue] = {"parts": parts}
    return RESPONSE.validate_python(response)


def nested(depth: int) -> JsonValue:
    """An empty array inside `depth` arrays."""
    value: JsonValue = []
    for _ in range(depth):
        value = [value]
    return value


def raw_tool_call(tool_name: str, arguments: str) -> ModelResponse:
    """One response with a call of `tool_name` whose arguments are the JSON text."""
    part: dict[str, JsonValue] = {
        "part_kind": "tool-call",
        "tool_name": tool_name,
        "args": arguments,
    }
    response: dict[str, JsonValue] = {"parts": [part]}
    return RESPONSE.validate_python(response)


def calls_sharing_an_id(*calls: tuple[str, Mapping[str, JsonValue]]) -> ModelResponse:
    """One response whose calls, each a tool name and its arguments, share one id."""
    parts: list[JsonValue] = [
        {
            "part_kind": "tool-call",
            "tool_name": tool_name,
            "args": dict(arguments),
            "tool_call_id": "shared",
        }
        for tool_name, arguments in calls
    ]
    response: dict[str, JsonValue] = {"parts": parts}
    return RESPONSE.validate_python(response)


def tool_returns(message: ModelMessage) -> list[str]:
    """The text of every tool return a request carries, in order."""
    return [
        part.model_response_str()
        for part in message.parts
        if part.part_kind == "tool-return"
    ]


def user_prompt(request: ModelRequest) -> str | None:
    for part in request.parts:
        if part.part_kind == "user-prompt" and isinstance(part.content, str):
            return part.content
    return None


def text_reply(content: str) -> ModelResponse:
    """One response that only says `content`."""
    part: dict[str, JsonValue] = {"part_kind": "text", "content": content}
    response: dict[str, JsonValue] = {"parts": [part]}
    return RESPONSE.validate_python(response)


@final
class ScriptedStart:
    """Scripted client model: starts the Task with the posted text, unchanged.

    With `responses`, the model answers its requests with them in order
    instead. With `error`, it raises it. `prompts`, `instructions` and
    `function_tools` record what each request was given, and `returns` the
    tool returns the model was shown.
    """

    def __init__(
        self,
        responses: Sequence[ModelResponse] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.responses = responses
        self.error = error
        self.prompts: list[str] = []
        self.instructions: list[str | None] = []
        self.function_tools: list[list[str]] = []
        self.returns: list[str] = []
        self.model = FunctionModel(self.answer)

    async def answer(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> ModelResponse:
        await asyncio.sleep(0)
        opening = messages[0]
        assert opening.kind == "request"
        prompt = user_prompt(opening)
        assert prompt is not None
        self.prompts.append(prompt)
        self.instructions.append(info.instructions)
        self.function_tools.append([tool.name for tool in info.function_tools])
        self.returns.extend(tool_returns(messages[-1]))
        if self.error is not None:
            raise self.error
        if self.responses is not None:
            return self.responses[len(self.prompts) - 1]
        return tool_calls(ANALYZE_TEXT, [{"description": prompt}])


@final
class FastPolls:
    """A pause between polls that records its length and sleeps a hundredth of it.

    `polled` is set once the first pause starts, so the wait has read the Task.
    `between` holds the wait asleep, so that no poll is in flight inside it.
    """

    def __init__(self) -> None:
        self.seconds: list[float] = []
        self.polled = asyncio.Event()
        self._asleep = asyncio.Event()
        self._free = asyncio.Event()
        self._free.set()
        self._counted: list[tuple[int, asyncio.Event]] = []
        self._barrier: asyncio.Event | None = None
        self._barrier_entries = 0
        self._barrier_counted: list[tuple[int, asyncio.Event]] = []

    def arm(self) -> None:
        """Hold every pause entered from now on until `release`."""
        self._barrier = asyncio.Event()
        self._barrier_entries = 0
        self._barrier_counted = []

    def release(self) -> None:
        """Let every held pause, and every later one, run its course."""
        if self._barrier is not None:
            self._barrier.set()

    async def entered(self, pauses: int = 1) -> None:
        """Wait until `pauses` pauses were entered since `arm`."""
        if self._barrier_entries >= pauses:
            return
        reached = asyncio.Event()
        self._barrier_counted.append((pauses, reached))
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await reached.wait()

    async def after(self, pauses: int) -> None:
        """Wait until the wait has paused at least `pauses` times."""
        if len(self.seconds) >= pauses:
            return
        reached = asyncio.Event()
        self._counted.append((pauses, reached))
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await reached.wait()

    async def __call__(self, seconds: float) -> None:
        self.seconds.append(seconds)
        for pauses, reached in self._counted:
            if len(self.seconds) >= pauses:
                reached.set()
        self.polled.set()
        self._asleep.set()
        try:
            await self._held()
            await asyncio.sleep(seconds / 100)
            _ = await self._free.wait()
        finally:
            self._asleep.clear()

    async def _held(self) -> None:
        barrier = self._barrier
        if barrier is None or barrier.is_set():
            return
        self._barrier_entries += 1
        for pauses, reached in self._barrier_counted:
            if self._barrier_entries >= pauses:
                reached.set()
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await barrier.wait()

    @asynccontextmanager
    async def between(self) -> AsyncGenerator[None]:
        """Return once a wait is asleep and keep it asleep until the context exits."""
        self._free.clear()
        try:
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await self._asleep.wait()
            yield
        finally:
            self._free.set()


def client_traces(capfire: CaptureLogfire) -> set[int]:
    """The trace ids of the client's own `task endings` readers and `task wait`s."""
    return {
        span_context(span).trace_id
        for span in capfire.exporter.exported_spans
        if span.name in {ENDINGS_SPAN, WAIT_SPAN}
    }


def stream_opens(capfire: CaptureLogfire) -> dict[str, int]:
    """How many event streams of each ending type the client's readers opened so far."""
    readers = client_traces(capfire)
    return {
        event_type: len(
            {
                span_context(span).span_id
                for span in capfire.exporter.exported_spans
                if span.name == f"MCP send events/stream {event_type}"
                and (span.attributes or {}).get("logfire.span_type") == "pending_span"
                and span_context(span).trace_id in readers
            }
        )
        for event_type in ENDING_TYPES
    }


async def wait_for_client_loss(capfire: CaptureLogfire) -> None:
    """Wait until the client's own readers or waits logged a connection loss."""
    for _ in range(int(EVENT_TIMEOUT / LOG_POLL_SECONDS)):
        readers = client_traces(capfire)
        if any(span_context(log).trace_id in readers for log in logs(capfire, LOST)):
            return
        await asyncio.sleep(LOG_POLL_SECONDS)
    msg = "the client never lost its connection"
    raise AssertionError(msg)


async def reopened_streams(capfire: CaptureLogfire, before: dict[str, int]) -> None:
    """Wait until every ending type opened a stream after the `before` counts."""
    for _ in range(int(EVENT_TIMEOUT / REOPEN_POLL)):
        opened = stream_opens(capfire)
        if all(opened[event_type] > before[event_type] for event_type in ENDING_TYPES):
            return
        await asyncio.sleep(REOPEN_POLL)
    msg = "an ending feed was never reopened"
    raise AssertionError(msg)


async def skill_read(capfire: CaptureLogfire) -> None:
    """Wait until the event agent has read the skill, so it only waits on its model."""
    for _ in range(int(EVENT_TIMEOUT / REOPEN_POLL)):
        if finished(capfire, "resources/read"):
            return
        await asyncio.sleep(REOPEN_POLL)
    msg = "the event agent never read the skill"
    raise AssertionError(msg)


def http_health(url: str) -> Callable[[], Awaitable[None]]:
    """The health check of the MCP server at `url`, as the entry point builds it."""

    async def check() -> None:
        await Probe.check(url, dependencies.PROBE_TIMEOUT_SECONDS)

    return check


async def healthy() -> None:
    """A health check of a server that always answers."""


async def unhealthy() -> None:
    """A health check of a server that never answers."""
    raise UnavailableError
