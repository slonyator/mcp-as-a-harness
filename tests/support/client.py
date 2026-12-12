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
from typing import Final, final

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
    COMPLETE_TASK,
    CREATE_TASK,
    PROCESS_TASK,
    Task,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    process_task_arguments,
    task_from_result,
)
from tests.conftest import EVENT_TIMEOUT
from tests.spans import logs

REPLY = "created"
LOST: Final = "MCP connection lost"
REOPENED: Final = "MCP connection reopened"
INFO: Final = 9
WARN: Final = 13
ERROR: Final = 17
LOG_POLL_SECONDS: Final = 0.01
RESULT: Final = TaskResult(summary="Done.", keywords=["one", "two", "three"])
REQUEST_SPAN: Final = "GET /events"
POLL_SPAN: Final = "MCP send events/poll task.completed"
INSTRUMENTATION: Final = "opentelemetry.instrumentation.fastapi"
RESPONSE = TypeAdapter(ModelResponse)
type BeforeToolCall = Callable[[str], Awaitable[None]]


async def create_and_complete[TransportT: ClientTransport](
    client: Client[TransportT], description: str
) -> Task:
    """Create a task and complete it, as a client and a worker would."""
    created = task_from_result(
        await client.call_tool(CREATE_TASK, create_task_arguments(description))
    )
    arguments = complete_task_arguments(created.task_id, RESULT)
    return task_from_result(await client.call_tool(COMPLETE_TASK, arguments))


async def created_task_id[TransportT: ClientTransport](
    client: Client[TransportT], description: str
) -> str:
    """Make the server emit one `task.created`; return the new task's id."""
    created = task_from_result(
        await client.call_tool(CREATE_TASK, create_task_arguments(description))
    )
    return created.task_id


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


@contextmanager
def instrumented(app: FastAPI) -> Generator[None]:
    """Trace the app's requests as `__main__` does."""
    with logfire.instrument_fastapi(app):
        yield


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
    instrument: Callable[[FastAPI], AbstractContextManager[None]] = (
        logfire.instrument_fastapi
    )
    with ExitStack() as undo:

        def instrument_and_undo(app: FastAPI) -> AbstractContextManager[None]:
            instrumentation = instrument(app)
            _ = undo.enter_context(instrumentation)
            return instrumentation

        def keep_scopes(self: Logfire, *scopes: str) -> None:
            del self, scopes

        monkeypatch.setattr("logfire.instrument_fastapi", instrument_and_undo)
        monkeypatch.setattr(Logfire, "suppress_scopes", keep_scopes)
        yield


def assert_request_span_holds_its_subscription(capfire: CaptureLogfire) -> None:
    """One finished request span is the parent of its subscription's first poll."""
    [request] = request_spans(capfire)
    context = request.get_span_context()
    assert context is not None
    [poll] = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == POLL_SPAN
        and span.parent is not None
        and (span.parent.span_id == context.span_id)
        and (span.attributes is not None)
        and (span.attributes.get("logfire.span_type") == "span")
    ]
    assert poll.parent is not None
    assert poll.parent.trace_id == context.trace_id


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


def tool_call(tool_name: str, arguments: Mapping[str, JsonValue]) -> ModelResponse:
    part: dict[str, JsonValue] = {
        "part_kind": "tool-call",
        "tool_name": tool_name,
        "args": dict(arguments),
    }
    parts: list[JsonValue] = [part]
    response: dict[str, JsonValue] = {"parts": parts}
    return RESPONSE.validate_python(response)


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
    ) -> None:
        self._calls_per_response = calls_per_response
        self._reply_error = reply_error
        self.prompts: list[str] = []
        self.tool_names: list[list[str]] = []
        self.returns: list[list[str]] = []
        self._before_tool_call = before_tool_call
        self.model = FunctionModel(self._respond)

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
        arguments = process_task_arguments(prompt)
        return tool_calls(PROCESS_TASK, [arguments] * self._calls_per_response[made])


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
        await asyncio.sleep(seconds / 100)
        _ = await self._free.wait()
        self._asleep.clear()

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
