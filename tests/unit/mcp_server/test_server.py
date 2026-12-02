import asyncio
import logging
import re

import pytest
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from fastmcp.exceptions import ToolError
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension, EventsExtension
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import BaseModel, JsonValue

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    GET_TASK,
    SKILL_FILE,
    SKILL_NAME,
    SKILL_URI,
    TASK_COMPLETED,
    TASK_CREATED,
    TaskCompleted,
    TaskCreated,
    TaskResult,
    complete_task_arguments,
    create_task_arguments,
    get_task_arguments,
    task_completed_from,
    task_created_from,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.server import SKILLS_DIR
from mcp_harness.mcp_server.timer import AUTONOMOUS_DESCRIPTION
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, connect, listen
from tests.spans import exception_types, server_span

RESULT_ONE = TaskResult(summary="One sentence.", keywords=["x", "y", "z"])
RESULT_TWO = TaskResult(summary="Another one.", keywords=["p", "q", "r"])
CREATED_LOG = "task created {task_id} source={source}"
TIMER_DELAY_SECONDS = 1.0


class Schema(BaseModel):
    properties: dict[str, JsonValue]
    required: list[str]


class Advertised(BaseModel):
    output_schema: Schema | None


async def create_task_id(client: InMemoryClient, description: str = "text") -> str:
    task = task_from_result(
        await client.call_tool(CREATE_TASK, create_task_arguments(description))
    )
    return task.task_id


def skills_client() -> Client[FastMCPTransport]:
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    return Client(FastMCPTransport(create_server()), extensions=extensions)


def log_spans(capfire: CaptureLogfire, name: str) -> list[ReadableSpan]:
    return [span for span in capfire.exporter.exported_spans if span.name == name]


def timer_logs(capfire: CaptureLogfire) -> list[ReadableSpan]:
    return [
        span
        for span in log_spans(capfire, CREATED_LOG)
        if span.attributes is not None and span.attributes["source"] == "timer"
    ]


def task_id_of(span: ReadableSpan) -> str:
    assert span.attributes is not None
    task_id = span.attributes["task_id"]
    assert isinstance(task_id, str)
    return task_id


async def wait_for_timer_log(capfire: CaptureLogfire) -> ReadableSpan:
    for _ in range(500):
        logs = timer_logs(capfire)
        if logs:
            return logs[0]
        await asyncio.sleep(0.01)
    msg = "timer never logged a created task"
    raise AssertionError(msg)


def stacktraces(span: ReadableSpan) -> str:
    return "".join(
        str(event.attributes["exception.stacktrace"])
        for event in span.events
        if event.name == "exception" and event.attributes is not None
    )


def error_logs(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.ERROR
    ]


class TestCreateServer:
    @pytest.mark.asyncio
    async def test_exposes_exactly_the_three_task_tools(self) -> None:
        async with connect(create_server()) as client:
            tools = await client.list_tools()

        assert {tool.name for tool in tools} == {CREATE_TASK, GET_TASK, COMPLETE_TASK}
        assert len(tools) == 3

    @pytest.mark.asyncio
    async def test_create_task_stores_a_pending_task_and_emits_task_created(
        self,
    ) -> None:
        async with connect(create_server()) as client:
            received = await listen(client, TASK_CREATED, count=2)
            first = task_from_result(
                await client.call_tool(CREATE_TASK, create_task_arguments("Some text."))
            )
            second = task_from_result(
                await client.call_tool(
                    CREATE_TASK, create_task_arguments("Other text.")
                )
            )
            occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)

        assert [o.event_id for o in occurrences] == [first.task_id, second.task_id]
        assert task_created_from(occurrences[0]) == TaskCreated(task_id=first.task_id)
        assert first.status == "pending"
        assert first.result is None
        assert first.description == "Some text."
        assert re.fullmatch(r"[0-9a-f]{32}", first.task_id)

    @pytest.mark.asyncio
    async def test_create_task_logs_the_creation_with_its_source(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(create_server()) as client:
            task = task_from_result(
                await client.call_tool(CREATE_TASK, create_task_arguments("Some text."))
            )

        [log] = log_spans(capfire, CREATED_LOG)
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert log.attributes["source"] == "client"
        assert (
            log.attributes["logfire.msg"]
            == f"task created {task.task_id} source=client"
        )

    @pytest.mark.asyncio
    async def test_get_task_returns_the_created_task_every_time(self) -> None:
        async with connect(create_server()) as client:
            created = task_from_result(
                await client.call_tool(
                    CREATE_TASK, create_task_arguments("write report")
                )
            )
            fetched = task_from_result(
                await client.call_tool(GET_TASK, get_task_arguments(created.task_id))
            )
            again = task_from_result(
                await client.call_tool(GET_TASK, get_task_arguments(created.task_id))
            )

        assert fetched == created
        assert again == created
        assert created.status == "pending"
        assert created.result is None

    @pytest.mark.asyncio
    async def test_get_task_advertises_the_task_schema(self) -> None:
        async with connect(create_server()) as client:
            tools = {tool.name: tool for tool in await client.list_tools()}

        advertised = Advertised.model_validate_json(
            tools[GET_TASK].model_dump_json(include={"output_schema"})
        )
        assert advertised.output_schema is not None
        assert set(advertised.output_schema.properties) == {
            "task_id",
            "description",
            "status",
            "result",
        }
        assert set(advertised.output_schema.required) == {
            "task_id",
            "description",
            "status",
        }

    @pytest.mark.asyncio
    async def test_an_unknown_task_is_not_a_server_error(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with connect(create_server()) as client:
            with pytest.raises(ToolError) as raised:
                _ = await client.call_tool(GET_TASK, get_task_arguments("nope"))

        span = server_span(capfire, f"tools/call {GET_TASK}")
        assert str(raised.value) == "Unknown task_id: nope"
        assert exception_types(span) == []
        assert error_logs(caplog) == []

    @pytest.mark.asyncio
    async def test_completing_an_unknown_task_records_an_exception(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with connect(create_server()) as client:
            with pytest.raises(ToolError) as raised:
                _ = await client.call_tool(
                    COMPLETE_TASK, complete_task_arguments("nope", RESULT_ONE)
                )

        assert str(raised.value) == "Unknown task_id: nope"
        span = server_span(capfire, f"tools/call {COMPLETE_TASK}")
        assert exception_types(span) == ["fastmcp.exceptions.ToolError"]
        assert error_logs(caplog) == ["Error calling tool 'complete_task'"]

    @pytest.mark.asyncio
    async def test_an_unexpected_tool_failure_records_an_exception(
        self,
        capfire: CaptureLogfire,
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async def broken_emit(
            _self: EventsExtension, _payload: BaseModel, *, event_id: str
        ) -> None:
            _ = event_id
            msg = "event bus down"
            raise RuntimeError(msg)

        monkeypatch.setattr(EventsExtension, "emit", broken_emit)
        async with connect(create_server()) as client:
            with pytest.raises(ToolError, match="event bus down"):
                _ = await client.call_tool(CREATE_TASK, create_task_arguments("text"))

        span = server_span(capfire, f"tools/call {CREATE_TASK}")
        assert exception_types(span) == ["fastmcp.exceptions.ToolError"]
        assert "RuntimeError: event bus down" in stacktraces(span)
        assert error_logs(caplog) == ["Error calling tool 'create_task'"]

    @pytest.mark.asyncio
    async def test_complete_task_emits_once_and_the_first_result_wins(self) -> None:
        async with connect(create_server()) as client:
            first_id = await create_task_id(client)
            sentinel_id = await create_task_id(client)
            received = await listen(client, TASK_COMPLETED, count=2)

            first = task_from_result(
                await client.call_tool(
                    COMPLETE_TASK, complete_task_arguments(first_id, RESULT_ONE)
                )
            )
            repeat = task_from_result(
                await client.call_tool(
                    COMPLETE_TASK, complete_task_arguments(first_id, RESULT_TWO)
                )
            )
            _ = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments(sentinel_id, RESULT_ONE)
            )
            fetched = task_from_result(
                await client.call_tool(GET_TASK, get_task_arguments(first_id))
            )
            occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)

        assert first.status == "completed"
        assert first.result == RESULT_ONE
        assert repeat == first
        assert fetched == first
        assert [o.event_id for o in occurrences] == [first_id, sentinel_id]
        assert task_completed_from(occurrences[0]) == TaskCompleted(task_id=first_id)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "keywords",
        [["a", "b"], ["a", "b", "c", "d"]],
        ids=["two_keywords", "four_keywords"],
    )
    async def test_complete_task_rejects_an_invalid_result_and_stays_pending(
        self, keywords: list[str]
    ) -> None:
        async with connect(create_server()) as client:
            task_id = await create_task_id(client)
            keyword_values: list[JsonValue] = [*keywords]
            result: dict[str, JsonValue] = {"summary": "s", "keywords": keyword_values}
            arguments: dict[str, JsonValue] = {"task_id": task_id, "result": result}
            with pytest.raises(ToolError):
                _ = await client.call_tool(COMPLETE_TASK, arguments)
            stored = task_from_result(
                await client.call_tool(GET_TASK, get_task_arguments(task_id))
            )
            completed = task_from_result(
                await client.call_tool(
                    COMPLETE_TASK, complete_task_arguments(task_id, RESULT_ONE)
                )
            )

        assert stored.status == "pending"
        assert stored.result is None
        assert completed.result == RESULT_ONE

    @pytest.mark.asyncio
    async def test_complete_task_logs_once(self, capfire: CaptureLogfire) -> None:
        async with connect(create_server()) as client:
            task_id = await create_task_id(client)
            _ = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments(task_id, RESULT_ONE)
            )
            _ = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments(task_id, RESULT_TWO)
            )

        [log] = log_spans(capfire, "task completed {task_id}")
        assert log.attributes is not None
        assert log.attributes["task_id"] == task_id
        assert log.attributes["logfire.msg"] == f"task completed {task_id}"

    @pytest.mark.asyncio
    async def test_lists_the_task_processing_skill(self) -> None:
        client = skills_client()
        async with client:
            skills = await client.list_skills()

        matching = [skill for skill in skills if skill.uri == SKILL_URI]
        assert len(matching) == 1
        assert matching[0].frontmatter.name == SKILL_NAME
        assert matching[0].frontmatter.description

    @pytest.mark.asyncio
    async def test_serves_the_shipped_skill_file(self) -> None:
        client = skills_client()
        async with client:
            skill = await client.read_skill(SKILL_URI)

        shipped = (SKILLS_DIR / SKILL_NAME / SKILL_FILE).read_bytes()
        assert skill.files[SKILL_FILE] == shipped

    @pytest.mark.asyncio
    async def test_a_delay_creates_one_timer_task_per_server(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server(autonomous_delay_seconds=0)
        async with connect(server) as client:
            log = await wait_for_timer_log(capfire)
            task = task_from_result(
                await client.call_tool(GET_TASK, get_task_arguments(task_id_of(log)))
            )
        async with connect(server) as client:
            _ = await create_task_id(client, "Sentinel.")

        assert len(timer_logs(capfire)) == 1
        assert task.description == AUTONOMOUS_DESCRIPTION
        assert task.status == "pending"
        assert task.result is None
        assert log.attributes is not None
        assert (
            log.attributes["logfire.msg"] == f"task created {task.task_id} source=timer"
        )

    @pytest.mark.asyncio
    async def test_without_a_delay_no_timer_task_is_created(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(create_server()) as client:
            _ = await create_task_id(client)

        assert timer_logs(capfire) == []

    @pytest.mark.asyncio
    async def test_the_timer_task_waits_for_its_delay(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(create_server(autonomous_delay_seconds=30)) as client:
            _ = await create_task_id(client)

        assert timer_logs(capfire) == []

    @pytest.mark.asyncio
    async def test_the_timer_task_emits_task_created(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server(autonomous_delay_seconds=TIMER_DELAY_SECONDS)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED)
            (occurrence,) = await asyncio.wait_for(received, EVENT_TIMEOUT)
            task = task_from_result(
                await client.call_tool(
                    GET_TASK, get_task_arguments(occurrence.event_id)
                )
            )

        assert task_created_from(occurrence) == TaskCreated(task_id=task.task_id)
        assert task.description == AUTONOMOUS_DESCRIPTION
        assert [task_id_of(span) for span in timer_logs(capfire)] == [task.task_id]
