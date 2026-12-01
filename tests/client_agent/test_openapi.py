"""The HTTP API the client agent publishes in its OpenAPI document."""

from typing import Annotated, Final

import pytest
from pydantic import BaseModel, Field, TypeAdapter

from mcp_harness.client_agent.api import create_app
from mcp_harness.mcp_server import create_server
from tests.client_agent.asgi import serving
from tests.client_agent.support import CreateTaskModel
from tests.conftest import connect

pytestmark = pytest.mark.asyncio


class _Response(BaseModel):
    content: dict[str, object]


class _Operation(BaseModel):
    operation_id: Annotated[str, Field(alias="operationId")]
    tags: list[str]
    responses: dict[str, _Response]


class _Components(BaseModel):
    schemas: dict[str, object]


class _Document(BaseModel):
    paths: dict[str, dict[str, _Operation]]
    components: _Components


_DOCUMENT: Final = TypeAdapter(_Document)
_JSON: Final = {"application/json"}
_EVENT_STREAM: Final = {"text/event-stream"}

type _Summary = tuple[str, list[str], dict[str, set[str]]]


def _summary(operation: _Operation) -> _Summary:
    """The operationId, tags and content types by status code."""
    content = {
        code: set(response.content) for code, response in operation.responses.items()
    }
    return operation.operation_id, operation.tags, content


async def test_openapi_lists_the_task_and_event_operations() -> None:
    server = create_server()
    scripted = CreateTaskModel()
    app = create_app(lambda: connect(server), server, scripted.model, attempts=1)
    async with serving(app) as served:
        response = await served.http.get("/openapi.json")
    assert response.status_code == 200
    document = _DOCUMENT.validate_json(response.content)
    assert set(document.paths) == {"/tasks", "/tasks/{task_id}", "/events"}
    operations = {
        (path, method): _summary(operation)
        for path, methods in document.paths.items()
        for method, operation in methods.items()
    }
    assert operations == {
        ("/tasks", "post"): (
            "create_task_tasks_post",
            ["tasks"],
            {"201": _JSON, "422": _JSON},
        ),
        ("/tasks/{task_id}", "get"): (
            "read_task_tasks__task_id__get",
            ["tasks"],
            {"200": _JSON, "422": _JSON},
        ),
        ("/events", "get"): (
            "stream_completions_events_get",
            ["events"],
            {"200": _EVENT_STREAM},
        ),
    }
    assert set(document.components.schemas) == {
        "HTTPValidationError",
        "NewTask",
        "Submission",
        "Task",
        "TaskResult",
        "TaskStatus",
        "ValidationError",
    }
