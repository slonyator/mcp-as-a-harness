from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Annotated, Final

import pytest
from fastmcp import FastMCP
from fastmcp.client.transports import FastMCPTransport
from logfire.testing import CaptureLogfire
from pydantic import BaseModel, Field, JsonValue, TypeAdapter

from mcp_harness.client_agent.api import CompletionWiring, create_app
from mcp_harness.client_agent.connection import PROTOCOL_ERROR, ConnectionFailedError
from mcp_harness.mcp_server import create_server
from tests.conftest import InMemoryClient, connect
from tests.e2e.stack import free_port
from tests.spans import logs
from tests.support.asgi import serving
from tests.support.client_agent import ERROR, CreateTaskModel, wait_for_logs
from tests.support.completion_source import InMemoryCompletionSource


def recording_server(events: list[str]) -> FastMCP[None]:
    """An MCP server that records each session opened on it while it is idle."""

    @asynccontextmanager
    async def lifespan(_server: FastMCP[None]) -> AsyncGenerator[None]:
        events.append("agent session opened")
        yield
        events.append("agent session closed")

    server: FastMCP[None] = FastMCP("agent-target", lifespan=lifespan)
    server.mount(create_server())
    return server


class Response(BaseModel):
    content: dict[str, JsonValue]


class Operation(BaseModel):
    operation_id: Annotated[str, Field(alias="operationId")]
    tags: list[str]
    responses: dict[str, Response]


class Components(BaseModel):
    schemas: dict[str, JsonValue]


class Document(BaseModel):
    paths: dict[str, dict[str, Operation]]
    components: Components


DOCUMENT: Final = TypeAdapter(Document)
JSON: Final = {"application/json"}
EVENT_STREAM: Final = {"text/event-stream"}
type Summary = tuple[str, list[str], dict[str, set[str]]]


def summary(operation: Operation) -> Summary:
    """The operationId, tags and content types by status code."""
    content = {
        code: set(response.content) for code, response in operation.responses.items()
    }
    return (operation.operation_id, operation.tags, content)


class TestCreateApp:
    @pytest.mark.asyncio
    async def test_startup_connects_the_events_client_before_serving(self) -> None:
        events: list[str] = []

        def events_connect() -> AbstractAsyncContextManager[InMemoryClient]:
            events.append("events client connect")
            return connect(create_server())

        app = create_app(events_connect, create_server(), "test", attempts=1)
        async with serving(app) as served:
            assert events == ["events client connect"]
            for text in ("first", "second"):
                response = await served.post_task({"text": text})
                assert response.status_code == 201

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "ending",
        [
            pytest.param(RuntimeError("broken"), id="runtime"),
            pytest.param(PROTOCOL_ERROR(-32000, "gone"), id="protocol"),
            pytest.param(None, id="clean"),
        ],
    )
    async def test_a_stopped_listener_refuses_streams_with_503_and_keeps_tasks(
        self, capfire: CaptureLogfire, ending: Exception | None
    ) -> None:
        source = InMemoryCompletionSource()
        server = create_server()
        scripted = CreateTaskModel()
        wiring = CompletionWiring[FastMCPTransport](source=lambda _events: source)
        app = create_app(
            lambda: connect(server),
            server,
            scripted.model,
            attempts=1,
            wiring=wiring,
        )
        async with serving(app) as served:
            async with served.events() as stream:
                source.subscriptions[0].end(ending)
                await wait_for_logs(capfire, "completion listener failed", 1)
                unread = await stream.rest()
            refused = await served.http.get("/events")
            created = await served.post_task({"text": "Some text."})

        [failure] = logs(capfire, "completion listener failed")
        assert failure.attributes is not None
        assert failure.attributes["logfire.level_num"] == ERROR
        assert [event.name for event in failure.events] == (
            [] if ending is None else ["exception"]
        )
        assert unread == ""
        assert (refused.status_code, refused.content) == (
            503,
            b'{"detail":"Completion listener stopped"}',
        )
        assert created.status_code == 201

    @pytest.mark.asyncio
    async def test_post_tasks_is_503_when_the_agent_cannot_connect(self) -> None:
        server = create_server()
        scripted = CreateTaskModel()
        unreachable = f"http://127.0.0.1:{free_port()}/mcp"
        app = create_app(
            lambda: connect(server), unreachable, scripted.model, attempts=1
        )
        async with serving(app) as served:
            response = await served.post_task({"text": "text"})
        assert response.status_code == 503
        assert response.headers["content-type"] == "application/json"
        assert response.content == b'{"detail":"MCP server unavailable"}'

    @pytest.mark.asyncio
    async def test_startup_fails_after_the_allowed_attempts(self) -> None:
        events: list[str] = []

        def unreachable() -> AbstractAsyncContextManager[InMemoryClient]:
            events.append("events client connect")
            msg = "Client failed to connect: All connection attempts failed"
            raise RuntimeError(msg)

        app = create_app(unreachable, recording_server(events), "test", attempts=2)
        with pytest.raises(ConnectionFailedError, match="after 2 attempts"):
            async with serving(app):
                pytest.fail("started unexpectedly")
        assert events == ["events client connect", "events client connect"]

    @pytest.mark.asyncio
    async def test_openapi_lists_the_task_and_event_operations(self) -> None:
        server = create_server()
        scripted = CreateTaskModel()
        app = create_app(lambda: connect(server), server, scripted.model, attempts=1)
        async with serving(app) as served:
            response = await served.http.get("/openapi.json")
        assert response.status_code == 200
        document = DOCUMENT.validate_json(response.content)
        assert set(document.paths) == {"/tasks", "/tasks/{task_id}", "/events"}
        operations = {
            (path, method): summary(operation)
            for path, methods in document.paths.items()
            for method, operation in methods.items()
        }
        assert operations == {
            ("/tasks", "post"): (
                "create_task_tasks_post",
                ["tasks"],
                {"201": JSON, "422": JSON},
            ),
            ("/tasks/{task_id}", "get"): (
                "read_task_tasks__task_id__get",
                ["tasks"],
                {"200": JSON, "422": JSON},
            ),
            ("/events", "get"): (
                "stream_completions_events_get",
                ["events"],
                {"200": EVENT_STREAM},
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
