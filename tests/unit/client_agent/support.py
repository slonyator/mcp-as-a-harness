"""Client-agent test support: a scripted model, a worker and telemetry checks."""

import asyncio
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from typing import Final, final, override

import logfire
from fastapi import FastAPI
from fastmcp import Client, FastMCP
from fastmcp.client.transports import ClientTransport
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from fastmcp_events import EventOccurrence, EventsExtension
from logfire.testing import CaptureLogfire
from mcp_types import CallToolRequestParams
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import TypeAdapter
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
    GET_TASK,
    TASK_COMPLETED,
    Task,
    TaskCompleted,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect, listen
from tests.spans import logs

REPLY = "created"
LOST: Final = "MCP events connection lost"
REOPENED: Final = "MCP events connection reopened"
# Logfire's numbers for the `info`, `warning` and `error` levels.
INFO: Final = 9
WARN: Final = 13
ERROR: Final = 17
_LOG_POLL_SECONDS: Final = 0.01
_RESULT: Final = TaskResult(summary="Done.", keywords=["one", "two", "three"])
_REQUEST_SPAN: Final = "GET /events"
_POLL_SPAN: Final = "MCP send events/poll task.completed"
# FastAPI emits a native span of the same name when the app is not instrumented.
_INSTRUMENTATION: Final = "opentelemetry.instrumentation.fastapi"
_RESPONSE = TypeAdapter(ModelResponse)
type BeforeToolCall = Callable[[str], Awaitable[None]]


async def create_and_complete[TransportT: ClientTransport](
    client: Client[TransportT], description: str
) -> Task:
    """Create a task and complete it, as a client and a worker would."""
    created = task_from_result(
        await client.call_tool(CREATE_TASK, create_task_arguments(description))
    )
    arguments = complete_task_arguments(created.task_id, _RESULT)
    return task_from_result(await client.call_tool(COMPLETE_TASK, arguments))


async def wait_for_logs(capfire: CaptureLogfire, template: str, count: int) -> None:
    """Wait until `count` logs with `template` have been captured."""
    for _ in range(int(EVENT_TIMEOUT / _LOG_POLL_SECONDS)):
        if len(logs(capfire, template)) >= count:
            return
        await asyncio.sleep(_LOG_POLL_SECONDS)
    msg = f"fewer than {count} logs {template!r} were captured"
    raise AssertionError(msg)


def logged_task_ids(capfire: CaptureLogfire, template: str) -> list[object]:
    """The `task_id` of every captured log with `template`, in order."""
    return [
        log.attributes["task_id"]
        for log in logs(capfire, template)
        if log.attributes is not None
    ]


async def completed_occurrences(task_ids: list[str]) -> list[EventOccurrence]:
    """The task.completed occurrences a server emits for `task_ids`, in order."""
    server: FastMCP[None] = FastMCP("completions")
    events = EventsExtension()
    server.add_extension(events)
    _ = events.event(TASK_COMPLETED)(TaskCompleted)
    async with connect(server) as client:
        received = await listen(client, TASK_COMPLETED, count=len(task_ids))
        for task_id in task_ids:
            await events.emit(TaskCompleted(task_id=task_id), event_id=task_id)
        return await asyncio.wait_for(received, EVENT_TIMEOUT)


@final
class CountGetTask(Middleware):
    """Server middleware that counts the get_task calls."""

    def __init__(self) -> None:
        self.calls = 0

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name == GET_TASK:
            self.calls += 1
        return await call_next(context)


def counted_server() -> tuple[FastMCP[None], CountGetTask]:
    """A server and the middleware counting its get_task calls."""
    server = create_server()
    fetches = CountGetTask()
    server.add_middleware(fetches)
    return server, fetches


@contextmanager
def instrumented(app: FastAPI) -> Generator[None]:
    """Trace the app's requests as `__main__` does."""
    with logfire.instrument_fastapi(app):
        yield


def request_spans(capfire: CaptureLogfire) -> list[ReadableSpan]:
    """The exported, finished `GET /events` request spans."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name == _REQUEST_SPAN
        and span.instrumentation_scope is not None
        and span.instrumentation_scope.name == _INSTRUMENTATION
        and span.attributes is not None
        and span.attributes.get("logfire.span_type") == "span"
    ]


def assert_request_span_holds_its_subscription(capfire: CaptureLogfire) -> None:
    """One finished request span is the parent of its subscription's first poll."""
    [request] = request_spans(capfire)
    context = request.get_span_context()
    assert context is not None
    [poll] = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == _POLL_SPAN
        and span.parent is not None
        and span.parent.span_id == context.span_id
        and span.attributes is not None
        and span.attributes.get("logfire.span_type") == "span"
    ]
    assert poll.parent is not None
    assert poll.parent.trace_id == context.trace_id


def connection_logs(capfire: CaptureLogfire) -> list[tuple[str, object, object]]:
    """The events connection's logs: message, level number and `attempt`."""
    return [
        (
            span.name,
            span.attributes["logfire.level_num"],
            span.attributes.get("attempt"),
        )
        for span in capfire.exporter.exported_spans
        if span.name in {LOST, REOPENED} and span.attributes is not None
    ]


def _tool_call(tool_name: str, arguments: dict[str, object]) -> ModelResponse:
    # ToolCallPart's class object is typed with Any; validate a plain dict instead.
    part: dict[str, object] = {
        "part_kind": "tool-call",
        "tool_name": tool_name,
        "args": arguments,
    }
    parts: list[dict[str, object]] = [part]
    response: dict[str, object] = {"parts": parts}
    return _RESPONSE.validate_python(response)


def _prompt(request: ModelRequest) -> str | None:
    for part in request.parts:
        if part.part_kind == "user-prompt" and isinstance(part.content, str):
            return part.content
    return None


@final
class CreateTaskModel:
    """Scripted model: `calls` create_task calls per prompt, then a text reply."""

    def __init__(
        self, before_tool_call: BeforeToolCall | None = None, calls: int = 1
    ) -> None:
        self._calls = calls
        self.prompts: list[str] = []
        self.tool_names: list[list[str]] = []
        self._before_tool_call = before_tool_call
        self.model = FunctionModel(self._respond)

    async def _respond(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> ModelResponse:
        self.tool_names.append([tool.name for tool in info.function_tools])
        last = messages[-1]
        assert last.kind == "request"
        returned = sum(
            part.part_kind == "tool-return"
            for message in messages
            for part in message.parts
        )
        if returned >= self._calls:
            return ModelResponse(parts=[TextPart(REPLY)])
        if returned:
            opening = messages[0]
            assert opening.kind == "request"
            first = _prompt(opening)
            return _tool_call(
                CREATE_TASK, create_task_arguments(f"{first} (call {returned + 1})")
            )
        prompt = _prompt(last)
        assert prompt is not None
        self.prompts.append(prompt)
        if self._before_tool_call is not None:
            await self._before_tool_call(prompt)
        return _tool_call(CREATE_TASK, create_task_arguments(prompt))
