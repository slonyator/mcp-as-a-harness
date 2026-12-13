import asyncio
from typing import Final

import logfire
import pytest
from fastapi import FastAPI
from fastmcp import FastMCP
from logfire.testing import CaptureLogfire
from pydantic import TypeAdapter
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client.api import App
from mcp_harness.client.gateway import Snapshot
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect
from tests.spans import exception_types, server_span
from tests.support.asgi import Served, serving
from tests.support.client import (
    REPLY,
    FastPolls,
    StartTaskModel,
    instrumentation_undone,
    wait_for_logs,
)
from tests.support.tasks import (
    RESULT,
    ending_tasks,
    hand_back_failure_when_waiting,
    hand_back_when_waiting,
)

STRINGS: Final = TypeAdapter(dict[str, str])
JSON_OBJECT: Final = TypeAdapter(dict[str, object])
READ_PAUSE: Final = 0.01


def only_talks(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    return ModelResponse(parts=[TextPart("I started task 1234.")])


def held_server() -> FastMCP[None]:
    return create_server(result_timeout_seconds=EVENT_TIMEOUT)


def app_on(server: FastMCP[None], scripted: StartTaskModel | None = None) -> FastAPI:
    model = (scripted or StartTaskModel()).model
    return App(
        lambda: connect(server), server, model, attempts=1, sleep=FastPolls()
    ).build()


async def posted(served: Served) -> str:
    response = await served.post_task({"text": "Some text."})
    return STRINGS.validate_json(response.content)["task_id"]


async def read_when_settled(served: Served, task_id: str) -> bytes:
    for _ in range(int(EVENT_TIMEOUT / READ_PAUSE)):
        response = await served.http.get(f"/tasks/{task_id}")
        if JSON_OBJECT.validate_json(response.content)["status"] != "working":
            return response.content
        await asyncio.sleep(READ_PAUSE)
    msg = f"task {task_id} never left working"
    raise AssertionError(msg)


class TestCreate:
    @pytest.mark.asyncio
    async def test_post_tasks_starts_a_task_and_returns_its_id(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        scripted = StartTaskModel()
        app = app_on(server, scripted)
        async with (
            connect(server),
            ending_tasks(server, capfire),
            serving(app) as served,
        ):
            response = await served.post_task({"text": "Summarize this text."})
            body = STRINGS.validate_json(response.content)
            read = await served.http.get(f"/tasks/{body['task_id']}")
        assert response.status_code == 201
        assert set(body) == {"task_id", "reply"}
        assert body["reply"] == REPLY
        assert scripted.prompts == ["Summarize this text."]
        assert read.status_code == 200

    @pytest.mark.parametrize("payload", [{"text": ""}, {"text": " \n\t "}, {}])
    @pytest.mark.asyncio
    async def test_post_tasks_rejects_blank_text_without_running_the_model(
        self, payload: dict[str, str], capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        scripted = StartTaskModel()
        app = app_on(server, scripted)
        async with (
            connect(server),
            ending_tasks(server, capfire),
            serving(app) as served,
        ):
            rejected = await served.post_task(payload)
            assert scripted.tool_names == []
            accepted = await served.post_task({"text": "  Some text.  "})
        assert rejected.status_code == 422
        assert accepted.status_code == 201
        assert scripted.prompts == ["Some text."]

    @pytest.mark.asyncio
    async def test_post_tasks_fails_when_the_model_starts_no_task(self) -> None:
        server = held_server()
        app = App(
            lambda: connect(server),
            server,
            FunctionModel(only_talks),
            attempts=1,
        ).build()
        async with serving(app) as served:
            response = await served.post_task({"text": "Some text."})
        assert response.status_code == 502
        assert STRINGS.validate_json(response.content) == {
            "detail": "The model did not start a task"
        }

    @pytest.mark.asyncio
    async def test_post_tasks_has_no_reply_when_the_model_fails_after_the_start(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        failing = StartTaskModel(reply_error=RuntimeError("model down"))
        app = app_on(server, failing)
        async with (
            connect(server),
            ending_tasks(server, capfire),
            serving(app) as served,
        ):
            response = await served.post_task({"text": "Some text."})
        body = JSON_OBJECT.validate_json(response.content)
        assert response.status_code == 201
        assert body.keys() == {"task_id", "reply"}
        assert body["reply"] is None

    @pytest.mark.asyncio
    async def test_a_model_run_without_a_task_records_an_exception(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        server = held_server()
        app = App(
            lambda: connect(server),
            server,
            FunctionModel(only_talks),
            attempts=1,
        ).build()
        with instrumentation_undone(monkeypatch):
            _ = logfire.instrument_fastapi(app)
            async with serving(app) as served:
                response = await served.post_task({"text": "Some text."})
        span = server_span(capfire, "POST /tasks")
        assert response.status_code == 502
        assert span.attributes is not None
        assert span.attributes["http.status_code"] == 502
        assert exception_types(span) == ["fastapi.exceptions.HTTPException"]


class TestRead:
    @pytest.mark.asyncio
    async def test_get_task_reads_a_waiting_task_as_working(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        async with (
            connect(server),
            ending_tasks(server, capfire),
            serving(app_on(server)) as served,
        ):
            task_id = await posted(served)
            response = await served.http.get(f"/tasks/{task_id}")
        assert response.status_code == 200
        assert response.content == (
            f'{{"task_id":"{task_id}","status":"working"}}'.encode()
        )

    @pytest.mark.asyncio
    async def test_get_task_reads_a_result_without_an_error_key(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        async with connect(server) as worker, serving(app_on(server)) as served:
            task_id = await posted(served)
            await hand_back_when_waiting(worker, capfire, task_id)
            content = await read_when_settled(served, task_id)
        assert Snapshot.model_validate_json(content) == Snapshot(
            task_id=task_id, status="completed", result=RESULT
        )
        assert set(JSON_OBJECT.validate_json(content)) == {
            "task_id",
            "status",
            "result",
        }

    @pytest.mark.asyncio
    async def test_get_task_reads_a_failure_without_a_result_key(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        async with connect(server) as worker, serving(app_on(server)) as served:
            task_id = await posted(served)
            await hand_back_failure_when_waiting(worker, capfire, task_id, "x")
            content = await read_when_settled(served, task_id)
        assert JSON_OBJECT.validate_json(content) == {
            "task_id": task_id,
            "status": "failed",
            "error": "x",
        }

    @pytest.mark.asyncio
    async def test_an_unknown_task_is_404_and_records_no_exception(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        server = held_server()
        app = app_on(server)
        with instrumentation_undone(monkeypatch):
            _ = logfire.instrument_fastapi(app)
            async with serving(app) as served:
                response = await served.http.get("/tasks/nope")
        span = server_span(capfire, "GET /tasks/{task_id}")
        assert response.status_code == 404
        assert response.headers["content-type"] == "application/json"
        assert response.content == b'{"detail":"task nope not found"}'
        assert span.attributes is not None
        assert span.attributes["http.status_code"] == 404
        assert exception_types(span) == []


class TestCancel:
    @pytest.mark.asyncio
    async def test_delete_cancels_a_running_task(self) -> None:
        server = held_server()
        async with (
            serving(app_on(server)) as served,
            served.events(graceful=True) as stream,
        ):
            task_id = await posted(served)
            response = await served.http.delete(f"/tasks/{task_id}")
            event = await stream.next_event()
            read = await read_when_settled(served, task_id)
        assert response.status_code == 204
        assert response.content == b""
        assert event["event"] == "task.cancelled"
        assert event["id"] == task_id
        assert JSON_OBJECT.validate_json(event["data"]) == {
            "task_id": task_id,
            "status": "cancelled",
        }
        assert JSON_OBJECT.validate_json(read) == {
            "task_id": task_id,
            "status": "cancelled",
        }

    @pytest.mark.asyncio
    async def test_delete_after_the_end_is_204_and_keeps_the_outcome(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        async with connect(server) as worker, serving(app_on(server)) as served:
            task_id = await posted(served)
            await hand_back_when_waiting(worker, capfire, task_id)
            await wait_for_logs(capfire, "task result {task_id}", 1)
            response = await served.http.delete(f"/tasks/{task_id}")
            read = await served.http.get(f"/tasks/{task_id}")
        assert response.status_code == 204
        assert Snapshot.model_validate_json(read.content).status == "completed"

    @pytest.mark.asyncio
    async def test_an_unknown_task_is_404_and_records_no_exception(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        server = held_server()
        app = app_on(server)
        with instrumentation_undone(monkeypatch):
            _ = logfire.instrument_fastapi(app)
            async with serving(app) as served:
                response = await served.http.delete("/tasks/nope")
        span = server_span(capfire, "DELETE /tasks/{task_id}")
        assert response.status_code == 404
        assert response.content == b'{"detail":"task nope not found"}'
        assert exception_types(span) == []


class TestStream:
    @pytest.mark.asyncio
    async def test_events_streams_a_completion_with_its_read_body(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        async with (
            connect(server) as worker,
            serving(app_on(server)) as served,
            served.events(graceful=True) as stream,
        ):
            task_id = await posted(served)
            await hand_back_when_waiting(worker, capfire, task_id)
            event = await stream.next_event()
            read = await read_when_settled(served, task_id)
        assert stream.status == 200
        assert stream.headers[b"content-type"].startswith(b"text/event-stream")
        assert set(event) == {"event", "id", "data"}
        assert event["event"] == "task.completed"
        assert event["id"] == task_id
        assert Snapshot.model_validate_json(
            event["data"]
        ) == Snapshot.model_validate_json(read)

    @pytest.mark.asyncio
    async def test_events_streams_a_failure(self, capfire: CaptureLogfire) -> None:
        server = held_server()
        async with (
            connect(server) as worker,
            serving(app_on(server)) as served,
            served.events(graceful=True) as stream,
        ):
            task_id = await posted(served)
            await hand_back_failure_when_waiting(worker, capfire, task_id, "x")
            event = await stream.next_event()
        assert event["event"] == "task.failed"
        assert event["id"] == task_id
        assert Snapshot.model_validate_json(event["data"]) == Snapshot(
            task_id=task_id, status="failed", error="x"
        )

    @pytest.mark.asyncio
    async def test_events_sends_each_outcome_to_every_connected_client(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        async with (
            connect(server) as worker,
            serving(app_on(server)) as served,
            served.events() as first,
            served.events(graceful=True) as second,
        ):
            task_id = await posted(served)
            await hand_back_when_waiting(worker, capfire, task_id)
            received = [await first.next_event(), await second.next_event()]
        assert [event["id"] for event in received] == [task_id, task_id]

    @pytest.mark.asyncio
    async def test_events_replays_nothing_to_a_later_stream(
        self, capfire: CaptureLogfire
    ) -> None:
        server = held_server()
        async with (
            connect(server) as worker,
            serving(app_on(server)) as served,
        ):
            before = await posted(served)
            await hand_back_when_waiting(worker, capfire, before)
            await wait_for_logs(capfire, "task result {task_id}", 1)
            async with served.events(graceful=True) as stream:
                after = await posted(served)
                await hand_back_when_waiting(worker, capfire, after)
                event = await stream.next_event()
        assert event["id"] == after
