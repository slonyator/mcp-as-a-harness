import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import Final, final, override

import logfire
import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import ClientTransport, FastMCPTransport
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools import ToolResult
from fastmcp_events import EventOccurrence, EventsExtension, EventSubscription
from logfire.testing import CaptureLogfire
from mcp import MCPError
from mcp_types import CallToolRequestParams
from opentelemetry._logs import SeverityNumber
from pydantic import TypeAdapter, ValidationError
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client_agent.api import create_app
from mcp_harness.client_agent.listener import (
    CompletionResults,
    completed_tasks,
    fetch_task,
    subscribe_from_now,
)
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
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.spans import exception_types, logs, server_span
from tests.unit.client_agent.asgi import serving
from tests.unit.client_agent.support import (
    REPLY,
    CreateTaskModel,
    assert_request_span_holds_its_subscription,
    counted_server,
    create_and_complete,
    instrumented,
    logged_task_ids,
    request_spans,
    wait_for_logs,
)

STRINGS: Final = TypeAdapter(dict[str, str])
RESULT: Final = TaskResult(summary="Done.", keywords=["one", "two", "three"])


def only_talks(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    return ModelResponse(parts=[TextPart("I created task 1234.")])


RESULT_LOG: Final = "task result {task_id}"
FOLLOW_UP_WAIT: Final = 0.2


def hold_subscriptions(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Keep every subscription from opening its stream until the gate is set."""
    gate = asyncio.Event()

    async def held(
        subscription: EventSubscription, results: CompletionResults
    ) -> AsyncGenerator[Task]:
        _ = await gate.wait()
        async with aclosing(completed_tasks(subscription, results)) as tasks:
            async for task in tasks:
                yield task

    monkeypatch.setattr("mcp_harness.client_agent.tasks.completed_tasks", held)
    return gate


def gate_fetches(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Keep every completed task from being fetched until the gate is set."""
    gate = asyncio.Event()

    async def gated[TransportT: ClientTransport](
        client: Client[TransportT], task_id: str
    ) -> Task:
        _ = await gate.wait()
        return await fetch_task(client, task_id)

    monkeypatch.setattr("mcp_harness.client_agent.listener.fetch_task", gated)
    return gate


def fail_first_fetch(monkeypatch: pytest.MonkeyPatch, error: Exception) -> None:
    """Raise `error` instead of fetching the first completed task."""
    failed: list[str] = []

    async def failing[TransportT: ClientTransport](
        client: Client[TransportT], task_id: str
    ) -> Task:
        if not failed:
            failed.append(task_id)
            raise error
        return await fetch_task(client, task_id)

    monkeypatch.setattr("mcp_harness.client_agent.listener.fetch_task", failing)


def end_stream(
    monkeypatch: pytest.MonkeyPatch, module: str, error: Exception | None = None
) -> asyncio.Event:
    """Replace the subscriptions `module` takes with streams that only end.

    Each ends once the gate is set, raising `error` if given. `api` takes the
    listener's subscription, `tasks` the one of each event stream.
    """
    gate = asyncio.Event()

    class LostStream:
        cursor: str | None = None

        async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
            _ = await gate.wait()
            if error is not None:
                raise error
            nothing: list[EventOccurrence] = []
            for occurrence in nothing:
                yield occurrence

    async def subscribe(_client: object) -> LostStream:
        return LostStream()

    monkeypatch.setattr(
        f"mcp_harness.client_agent.{module}.subscribe_from_now", subscribe
    )
    return gate


@final
class InvalidFirstResult(Middleware):
    """Answer the first get_task with content that breaks the tool's schema."""

    def __init__(self) -> None:
        self.answered = False

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name != GET_TASK or self.answered:
            return await call_next(context)
        self.answered = True
        content: dict[str, object] = {"unexpected": True}
        return ToolResult(structured_content=content)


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
        assert scripted.tool_names == [[CREATE_TASK], [CREATE_TASK]]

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
                with pytest.raises(ValidationError):
                    _ = await served.http.get("/tasks/any")
        span = server_span(capfire, "GET /tasks/{task_id}")
        assert "pydantic_core._pydantic_core.ValidationError" in exception_types(span)


class TestStreamCompletions:
    @pytest.mark.asyncio
    async def test_events_streams_a_task_completed_right_after_connecting(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with (
                serving(app) as served,
                connect(server) as worker,
                served.events() as stream,
            ):
                assert stream.status == 200
                task = await create_and_complete(worker, "Some text.")
                event = await stream.next_event()
        assert stream.headers[b"content-type"].startswith(b"text/event-stream")
        assert set(event) == {"event", "id", "data"}
        assert event["event"] == "task.completed"
        assert event["id"] == task.task_id
        assert Task.model_validate_json(event["data"]) == task
        [log] = logs(capfire, "task result {task_id}")
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert log.attributes["logfire.msg"] == f"task result {task.task_id}"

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
    async def test_events_delivers_a_completion_that_precedes_the_open_stream(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gate = hold_subscriptions(monkeypatch)
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with serving(app) as served, connect(server) as worker:
                _ = await create_and_complete(worker, "Before connecting.")
                async with served.events() as stream:
                    task = await create_and_complete(worker, "While connected.")
                    gate.set()
                    event = await stream.next_event()
        assert event["id"] == task.task_id

    @pytest.mark.asyncio
    async def test_events_sends_each_completion_to_every_connected_client(
        self, capfire: CaptureLogfire
    ) -> None:
        server, fetches = counted_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with (
                serving(app) as served,
                connect(server) as worker,
                served.events() as first,
            ):
                async with served.events() as second:
                    one = await create_and_complete(worker, "One.")
                    received = [await first.next_event(), await second.next_event()]
                two = await create_and_complete(worker, "Two.")
                remaining = await first.next_event()
        assert [event["id"] for event in received] == [one.task_id, one.task_id]
        assert remaining["id"] == two.task_id
        assert logged_task_ids(capfire, RESULT_LOG) == [one.task_id, two.task_id]
        assert fetches.calls == 2

    @pytest.mark.asyncio
    async def test_events_skips_a_completion_fetched_when_connected_but_finished_before(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gate = gate_fetches(monkeypatch)
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with serving(app) as served, connect(server) as worker:
                before = await create_and_complete(worker, "Before connecting.")
                async with served.events() as stream:
                    during = await create_and_complete(worker, "While connected.")
                    gate.set()
                    event = await stream.next_event()
                    await wait_for_logs(capfire, RESULT_LOG, 2)
                    with pytest.raises(TimeoutError):
                        async with asyncio.timeout(FOLLOW_UP_WAIT):
                            _ = await stream.next_event()
        assert event["id"] == during.task_id
        assert logged_task_ids(capfire, RESULT_LOG) == [before.task_id, during.task_id]

    @pytest.mark.asyncio
    async def test_events_disconnecting_during_a_fetch_keeps_the_task_for_other_streams(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        gate = gate_fetches(monkeypatch)
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with (
                serving(app) as served,
                connect(server) as worker,
                served.events() as remaining,
            ):
                async with served.events():
                    task = await create_and_complete(worker, "Some text.")
                    await asyncio.sleep(FOLLOW_UP_WAIT)
                gate.set()
                event = await remaining.next_event()
        assert event["id"] == task.task_id

    @pytest.mark.parametrize(
        "error",
        [
            ToolError("Unknown task_id"),
            ValueError("unreadable task"),
            MCPError(code=-32603, message="Internal error"),
        ],
        ids=["tool-error", "value-error", "mcp-error"],
    )
    @pytest.mark.asyncio
    async def test_events_skips_a_task_whose_fetch_fails(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch, error: Exception
    ) -> None:
        fail_first_fetch(monkeypatch, error)
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with (
                serving(app) as served,
                connect(server) as worker,
                served.events() as stream,
            ):
                failed = await create_and_complete(worker, "Fails.")
                fetched = await create_and_complete(worker, "Succeeds.")
                event = await stream.next_event()
                async with served.events() as later:
                    assert later.status == 200
        assert event["id"] == fetched.task_id
        [log] = logs(capfire, "task result failed {task_id}")
        assert log.attributes is not None
        assert log.attributes["task_id"] == failed.task_id
        assert log.attributes["logfire.level_num"] == SeverityNumber.ERROR.value
        assert [event.name for event in log.events] == ["exception"]
        assert logged_task_ids(capfire, RESULT_LOG) == [fetched.task_id]
        assert logs(capfire, "completion listener failed") == []

    @pytest.mark.parametrize(
        "error",
        [
            RuntimeError("stream lost"),
            MCPError(code=-32000, message="Connection closed"),
            None,
        ],
        ids=["runtime-error", "mcp-error", "stream-ends"],
    )
    @pytest.mark.asyncio
    async def test_events_end_and_refuse_when_the_listener_stops(
        self,
        capfire: CaptureLogfire,
        monkeypatch: pytest.MonkeyPatch,
        error: Exception | None,
    ) -> None:
        gate = end_stream(monkeypatch, "api", error)
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with serving(app) as served:
                async with served.events() as stream:
                    gate.set()
                    assert await stream.rest() == ""
                async with asyncio.timeout(EVENT_TIMEOUT):
                    refused = await served.http.get("/events")
                posted = await served.post_task({"text": "Some text."})
        assert refused.status_code == 503
        assert refused.content == b'{"detail":"Completion listener stopped"}'
        assert posted.status_code == 201
        [log] = logs(capfire, "completion listener failed")
        assert log.attributes is not None
        assert log.attributes["logfire.level_num"] == SeverityNumber.ERROR.value
        recorded: list[str] = [] if error is None else ["exception"]
        assert [event.name for event in log.events or []] == recorded

    @pytest.mark.asyncio
    async def test_events_connected_just_before_the_listener_stops_end(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        held = hold_subscriptions(monkeypatch)
        lost = end_stream(monkeypatch, "api")
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with serving(app) as served, served.events() as stream:
                lost.set()
                await wait_for_logs(capfire, "completion listener failed", 1)
                held.set()
                assert await stream.rest() == ""

    @pytest.mark.asyncio
    async def test_events_end_when_their_own_subscription_ends(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ended = end_stream(monkeypatch, "tasks")
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with serving(app) as served, served.events() as stream:
                ended.set()
                assert await stream.rest() == ""

    @pytest.mark.asyncio
    async def test_events_waiting_for_a_fetch_end_when_the_listener_stops(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        lost = end_stream(monkeypatch, "api")
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with (
                connect(server) as worker,
                serving(app) as served,
                served.events() as stream,
            ):
                _ = await create_and_complete(worker, "Unrecorded.")
                await asyncio.sleep(FOLLOW_UP_WAIT)
                lost.set()
                assert await stream.rest() == ""

    @pytest.mark.asyncio
    async def test_events_skips_a_task_whose_result_breaks_the_tool_schema(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server()
        server.add_middleware(InvalidFirstResult())
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with (
                connect(server) as worker,
                serving(app) as served,
                served.events() as stream,
            ):
                failed = await create_and_complete(worker, "Invalid.")
                fetched = await create_and_complete(worker, "Valid.")
                event = await stream.next_event()
        assert event["id"] == fetched.task_id
        assert logged_task_ids(capfire, "task result failed {task_id}") == [
            failed.task_id
        ]
        assert logged_task_ids(capfire, RESULT_LOG) == [fetched.task_id]
        assert logs(capfire, "completion listener failed") == []

    @pytest.mark.asyncio
    async def test_events_are_refused_when_the_listener_stops_while_they_subscribe(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        lost = end_stream(monkeypatch, "api")

        async def subscribe_as_the_listener_stops[TransportT: ClientTransport](
            client: Client[TransportT],
        ) -> EventSubscription:
            lost.set()
            await wait_for_logs(capfire, "completion listener failed", 1)
            return await subscribe_from_now(client)

        monkeypatch.setattr(
            "mcp_harness.client_agent.tasks.subscribe_from_now",
            subscribe_as_the_listener_stops,
        )
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with serving(app) as served, served.events() as stream:
                body = await stream.rest()
        assert stream.status == 503
        assert body == '{"detail":"Completion listener stopped"}'

    @pytest.mark.asyncio
    async def test_events_stream_fails_when_its_subscription_fails_on_a_live_client(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        failing = end_stream(monkeypatch, "tasks", RuntimeError("broken subscription"))
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)

        async def follow() -> None:
            async with served.events() as stream:
                failing.set()
                _ = await stream.rest()

        with tolerate_unclosed_push_stream():
            async with serving(app) as served:
                with pytest.raises(ExceptionGroup) as raised:
                    await follow()
        assert raised.group_contains(
            RuntimeError, match="broken subscription", depth=None
        )

    @pytest.mark.asyncio
    async def test_events_end_when_their_subscription_fails_with_its_client_gone(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _ = end_stream(monkeypatch, "api")

        @final
        class DyingStream:
            cursor: str | None = None

            def __init__(self, client: Client[FastMCPTransport]) -> None:
                self._client = client

            async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
                monkeypatch.setattr(self._client, "is_connected", lambda: False)
                nothing: list[EventOccurrence] = []
                for occurrence in nothing:
                    yield occurrence
                msg = "session closed"
                raise RuntimeError(msg)

        async def subscribe(client: Client[FastMCPTransport]) -> DyingStream:
            return DyingStream(client)

        monkeypatch.setattr(
            "mcp_harness.client_agent.tasks.subscribe_from_now", subscribe
        )
        server = create_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with serving(app) as served, served.events() as stream:
                assert await stream.rest() == ""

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
