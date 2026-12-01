"""What the instrumented app records on its request spans."""

import logfire
import pytest
from fastmcp import FastMCP
from fastmcp_events import EventsExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind
from pydantic import ValidationError
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client_agent.api import create_app
from mcp_harness.contract import TASK_COMPLETED, TaskCompleted
from mcp_harness.mcp_server import create_server
from tests.client_agent.asgi import serving
from tests.conftest import connect

pytestmark = pytest.mark.asyncio


def _request_span(capfire: CaptureLogfire, name: str) -> ReadableSpan:
    """The one finished server span of the request called `name`."""
    [span] = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == name
        and span.kind is SpanKind.SERVER
        and span.attributes is not None
        and span.attributes.get("logfire.span_type") != "pending_span"
    ]
    return span


def _exception_types(span: ReadableSpan) -> list[object]:
    return [
        event.attributes["exception.type"]
        for event in span.events
        if event.name == "exception" and event.attributes is not None
    ]


def _only_talks(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    return ModelResponse(parts=[TextPart("I created task 1234.")])


async def test_a_model_run_without_a_task_records_an_exception(
    capfire: CaptureLogfire,
) -> None:
    server = create_server()
    model = FunctionModel(_only_talks)
    app = create_app(lambda: connect(server), server, model, attempts=1)
    with logfire.instrument_fastapi(app):
        async with serving(app) as served:
            response = await served.post_task({"text": "Some text."})
    span = _request_span(capfire, "POST /tasks")
    assert response.status_code == 502
    assert span.attributes is not None
    assert span.attributes["http.status_code"] == 502
    assert _exception_types(span) == ["fastapi.exceptions.HTTPException"]


async def test_an_unknown_task_records_no_exception(capfire: CaptureLogfire) -> None:
    server = create_server()
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with logfire.instrument_fastapi(app):
        async with serving(app) as served:
            response = await served.http.get("/tasks/nope")
    span = _request_span(capfire, "GET /tasks/{task_id}")
    assert response.status_code == 404
    assert response.headers["content-type"] == "application/json"
    assert response.content == b'{"detail":"Unknown task_id: nope"}'
    assert span.attributes is not None
    assert span.attributes["http.status_code"] == 404
    assert _exception_types(span) == []


async def test_an_unreadable_task_records_an_exception(
    capfire: CaptureLogfire,
) -> None:
    server: FastMCP[None] = FastMCP("broken")
    # Startup subscribes to task.completed, so the server must offer it.
    events = EventsExtension()
    server.add_extension(events)
    _ = events.event(TASK_COMPLETED)(TaskCompleted)

    def get_task(task_id: str) -> dict[str, str]:
        return {"task_id": task_id}

    _ = server.add_tool(get_task)
    app = create_app(lambda: connect(server), server, "test", attempts=1)
    with logfire.instrument_fastapi(app):
        async with serving(app) as served:
            with pytest.raises(ValidationError):
                _ = await served.http.get("/tasks/any")
    span = _request_span(capfire, "GET /tasks/{task_id}")
    assert "pydantic_core._pydantic_core.ValidationError" in _exception_types(span)
