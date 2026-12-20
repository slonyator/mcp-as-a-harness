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
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanContext
from opentelemetry.util.types import AttributeValue
from pydantic import JsonValue, TypeAdapter
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    TextPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.contract import (
    PROCESS_TASK,
    TASK_CREATED,
    Payload,
    TaskResult,
)
from mcp_harness.contract.upstream.tasks import ToolCall
from tests.conftest import EVENT_TIMEOUT, listen
from tests.spans import finished, logs, span_context

REPLY = "created"
ENDING_TYPES: Final = ("task.completed", "task.failed", "task.cancelled")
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


type BeforeToolCall = Callable[[str], Awaitable[None]]


async def created_task_id[TransportT: ClientTransport](
    client: Client[TransportT], description: str
) -> str:
    """Start a Task; return its id once the server has emitted `task.created`.

    The Task stays waiting, so a server that is stopped between tests ends it.
    """
    received = await listen(client, TASK_CREATED)
    task = await ToolCall.start(client, PROCESS_TASK, Payload.process(description))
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


@final
class ScriptedReview:
    """Scripted review: accepts, or asks for a revision with `feedback`.

    With `error`, the model raises it. With `held`, each answer waits for
    `release`; `entered` is set once a review asks. `prompts`, `instructions`
    and `function_tools` record what each review was given.
    """

    def __init__(
        self,
        feedback: str | None = None,
        error: Exception | None = None,
        *,
        held: bool = False,
    ) -> None:
        self.feedback = feedback
        self.error = error
        self.prompts: list[str] = []
        self.instructions: list[str | None] = []
        self.function_tools: list[list[str]] = []
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        if not held:
            self.release.set()
        self.model = FunctionModel(self.answer)

    @staticmethod
    def asked(info: AgentInfo) -> bool:
        """Whether a request is a review's: it offers the `accept` output tool."""
        return any(tool.name == "accept" for tool in info.output_tools)

    async def answer(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> ModelResponse:
        opening = messages[0]
        assert opening.kind == "request"
        prompt = user_prompt(opening)
        assert prompt is not None
        self.prompts.append(prompt)
        self.instructions.append(info.instructions)
        self.function_tools.append([tool.name for tool in info.function_tools])
        self.entered.set()
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await self.release.wait()
        if self.error is not None:
            raise self.error
        if self.feedback is None:
            return tool_calls("accept", [{}])
        return tool_calls("request_revision", [{"feedback": self.feedback}])


@final
class StartTaskModel:
    """Scripted model: each response makes that many process_task calls, then a reply.

    `calls_per_response` lists, response by response, how many parallel calls
    the model makes before it answers with text. `returns` records, for each
    request after the first, the tool returns it carried. With `reply_error`,
    the model raises it instead of replying.
    """

    def __init__(
        self,
        before_tool_call: BeforeToolCall | None = None,
        calls_per_response: Sequence[int] = (1,),
        reply_error: Exception | None = None,
        review: ScriptedReview | None = None,
    ) -> None:
        self._calls_per_response = calls_per_response
        self._reply_error = reply_error
        self._review = review or ScriptedReview()
        self.prompts: list[str] = []
        self.tool_names: list[list[str]] = []
        self.returns: list[list[str]] = []
        self._before_tool_call = before_tool_call
        self.model = FunctionModel(self._answer)

    async def _answer(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> ModelResponse:
        answer = self._review.answer if self._review.asked(info) else self._respond
        return await answer(messages, info)

    async def _respond(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> ModelResponse:
        self.tool_names.append([tool.name for tool in info.function_tools])
        opening = messages[0]
        assert opening.kind == "request"
        prompt = user_prompt(opening)
        assert prompt is not None
        made = sum(message.kind == "response" for message in messages)
        if made:
            self.returns.append(tool_returns(messages[-1]))
        else:
            self.prompts.append(prompt)
            if self._before_tool_call is not None:
                await self._before_tool_call(prompt)
        if made >= len(self._calls_per_response):
            if self._reply_error is not None:
                raise self._reply_error
            return ModelResponse(parts=[TextPart(REPLY)])
        arguments: list[dict[str, JsonValue]] = [{}] * self._calls_per_response[made]
        return tool_calls(PROCESS_TASK, arguments)


def request_link() -> SpanContext:
    """The span context of a request span, as a wait links to its POST."""
    with logfire.span("request"):
        return trace.get_current_span().get_span_context()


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
