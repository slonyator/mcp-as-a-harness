from typing import Final

import logfire
import pytest
from fastmcp import FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp_events import EventsExtension
from logfire.testing import CaptureLogfire
from pydantic import TypeAdapter, ValidationError
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client_agent.api import CompletionWiring, create_app
from mcp_harness.client_agent.completion_source import TaskReadError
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
    get_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import connect, tolerate_unclosed_push_stream
from tests.spans import exception_types, server_span
from tests.support.asgi import serving
from tests.support.client_agent import (
    REPLY,
    CreateTaskModel,
    assert_request_span_holds_its_subscription,
    create_and_complete,
    instrumented,
    request_spans,
)
from tests.support.completion_source import InMemoryCompletionSource

STRINGS: Final = TypeAdapter(dict[str, str])
RESULT: Final = TaskResult(summary="Done.", keywords=["one", "two", "three"])


def only_talks(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    return ModelResponse(parts=[TextPart("I created task 1234.")])


class TestCreateTask:
    @pytest.mark.asyncio
    async def test_post_tasks_creates_a_pending_task_and_returns_its_id(self) -> None:
        server = create_server()
        scripted = CreateTaskModel()
        app = create_app(lambda: connect(server), server, scripted.model, attempts=1)
        async with serving(app) as served, connect(server) as observer:
            response = await served.post_task({"text": "Summarize this text."})
            body = STRINGS.validate_json(response.content)
            arguments = get_task_arguments(body["task_id"])
            task = task_from_result(await observer.call_tool(GET_TASK, arguments))
        assert response.status_code == 201
        assert body == {"task_id": task.task_id, "reply": REPLY}
        assert scripted.prompts == ["Summarize this text."]
        assert task.description == "Summarize this text."
        assert task.status == "pending"

    @pytest.mark.parametrize("payload", [{"text": ""}, {"text": " \n\t "}, {}])
    @pytest.mark.asyncio
    async def test_post_tasks_rejects_blank_text_without_running_the_model(
        self, payload: dict[str, str]
    ) -> None:
        server = create_server()
        scripted = CreateTaskModel()
        app = create_app(lambda: connect(server), server, scripted.model, attempts=1)
        async with serving(app) as served:
            rejected = await served.post_task(payload)
            assert scripted.tool_names == []
            accepted = await served.post_task({"text": "  Some text.  "})
        assert rejected.status_code == 422
        assert accepted.status_code == 201
        assert scripted.prompts == ["Some text."]

    @pytest.mark.asyncio
    async def test_post_tasks_fails_when_the_model_creates_no_task(self) -> None:
        server = create_server()
        model = FunctionModel(only_talks)
        app = create_app(lambda: connect(server), server, model, attempts=1)
        async with serving(app) as served:
            response = await served.post_task({"text": "Some text."})
        assert response.status_code == 502
        assert STRINGS.validate_json(response.content) == {
            "detail": "The model did not create a task"
        }

    @pytest.mark.asyncio
    async def test_a_model_run_without_a_task_records_an_exception(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        model = FunctionModel(only_talks)
        app = create_app(lambda: connect(server), server, model, attempts=1)
        with logfire.instrument_fastapi(app):
            async with serving(app) as served:
                response = await served.post_task({"text": "Some text."})
        span = server_span(capfire, "POST /tasks")
        assert response.status_code == 502
        assert span.attributes is not None
        assert span.attributes["http.status_code"] == 502
        assert exception_types(span) == ["fastapi.exceptions.HTTPException"]


class TestReadTask:
    @pytest.mark.asyncio
    async def test_get_task_returns_the_task_from_the_mcp_server(self) -> None:
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        async with serving(app) as served, connect(server) as other:
            arguments = create_task_arguments("Created elsewhere.")
            created = task_from_result(await other.call_tool(CREATE_TASK, arguments))
            pending = await served.http.get(f"/tasks/{created.task_id}")
            completion = complete_task_arguments(created.task_id, RESULT)
            _ = await other.call_tool(COMPLETE_TASK, completion)
            completed = await served.http.get(f"/tasks/{created.task_id}")
        assert pending.status_code == 200
        assert Task.model_validate_json(pending.content) == created
        assert completed.status_code == 200
        assert Task.model_validate_json(completed.content) == Task(
            task_id=created.task_id,
            description="Created elsewhere.",
            status="completed",
            result=RESULT,
        )

    @pytest.mark.asyncio
    async def test_an_unknown_task_records_no_exception(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with logfire.instrument_fastapi(app):
            async with serving(app) as served:
                response = await served.http.get("/tasks/nope")
        span = server_span(capfire, "GET /tasks/{task_id}")
        assert response.status_code == 404
        assert response.headers["content-type"] == "application/json"
        assert response.content == b'{"detail":"Unknown task_id: nope"}'
        assert span.attributes is not None
        assert span.attributes["http.status_code"] == 404
        assert exception_types(span) == []

    @pytest.mark.asyncio
    async def test_an_unreadable_task_records_an_exception(
        self, capfire: CaptureLogfire
    ) -> None:
        server: FastMCP[None] = FastMCP("broken")
        events = EventsExtension()
        server.add_extension(events)
        _ = events.event(TASK_COMPLETED)(TaskCompleted)

        def get_task(task_id: str) -> dict[str, str]:
            return {"task_id": task_id}

        _ = server.add_tool(get_task)
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with logfire.instrument_fastapi(app):
            async with serving(app) as served:
                with pytest.raises(TaskReadError) as raised:
                    _ = await served.http.get("/tasks/any")
        span = server_span(capfire, "GET /tasks/{task_id}")
        assert isinstance(raised.value.__cause__, ValidationError)
        assert any(
            event.attributes is not None
            and "pydantic_core._pydantic_core.ValidationError"
            in str(event.attributes.get("exception.stacktrace"))
            for event in span.events
        )
        assert (
            "mcp_harness.client_agent.completion_source.TaskReadError"
            in exception_types(span)
        )


class TestStreamCompletions:
    @pytest.mark.asyncio
    async def test_events_streams_a_task_completed_right_after_connecting(
        self,
    ) -> None:
        source = InMemoryCompletionSource()
        server = create_server()
        wiring = CompletionWiring[FastMCPTransport](source=lambda _events: source)
        app = create_app(
            lambda: connect(server), server, "test", attempts=1, wiring=wiring
        )
        async with serving(app) as served, served.events() as stream:
            assert stream.status == 200
            task = source.complete("t")
            event = await stream.next_event()
        assert stream.headers[b"content-type"].startswith(b"text/event-stream")
        assert set(event) == {"event", "id", "data"}
        assert event["event"] == "task.completed"
        assert event["id"] == task.task_id
        assert Task.model_validate_json(event["data"]) == task

    @pytest.mark.asyncio
    async def test_events_delivers_a_completion_during_an_agent_run(self) -> None:
        server = create_server()
        delivered: list[tuple[str, str]] = []

        async def complete_elsewhere(_prompt: str) -> None:
            task = await create_and_complete(worker, "Elsewhere.")
            delivered.append((task.task_id, (await stream.next_event())["id"]))

        scripted = CreateTaskModel(before_tool_call=complete_elsewhere)
        app = create_app(lambda: connect(server), server, scripted.model, attempts=1)
        with tolerate_unclosed_push_stream():
            async with (
                serving(app) as served,
                connect(server) as worker,
                served.events() as stream,
            ):
                response = await served.post_task({"text": "Mine."})
        assert response.status_code == 201
        [(completed, streamed)] = delivered
        assert streamed == completed

    @pytest.mark.asyncio
    async def test_events_sends_each_completion_to_every_connected_client(
        self,
    ) -> None:
        source = InMemoryCompletionSource()
        server = create_server()
        wiring = CompletionWiring[FastMCPTransport](source=lambda _events: source)
        app = create_app(
            lambda: connect(server), server, "test", attempts=1, wiring=wiring
        )
        async with serving(app) as served, served.events() as first:
            async with served.events() as second:
                one = source.complete("one")
                received = [await first.next_event(), await second.next_event()]
            two = source.complete("two")
            remaining = await first.next_event()
        assert [event["id"] for event in received] == [one.task_id, one.task_id]
        assert remaining["id"] == two.task_id

    @pytest.mark.asyncio
    async def test_disconnecting_exports_the_request_span(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream(), instrumented(app):
            async with serving(app) as served, connect(server) as worker:
                async with served.events() as stream:
                    _ = await create_and_complete(worker, "Some text.")
                    _ = await stream.next_event()
                    assert request_spans(capfire) == []
                assert_request_span_holds_its_subscription(capfire)
