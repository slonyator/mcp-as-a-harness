import asyncio
import logging
import re
from datetime import datetime, timedelta
from typing import final, override

import pytest
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from fastmcp.exceptions import ToolError
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension, EventsExtension
from fastmcp_tasks import TasksExtension
from fastmcp_tasks.client import ToolTask
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import BaseModel, JsonValue

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    FAIL_TASK,
    GET_TASK,
    PROCESS_TASK,
    PROTOCOL_ERROR,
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
    fail_task_arguments,
    get_task_arguments,
    process_task_arguments,
    task_completed_from,
    task_created_from,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.server import EXECUTION_TTL, REDELIVERY_TIMEOUT, SKILLS_DIR
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, connect, listen
from tests.spans import error_records, exception_types, server_span
from tests.support.tasks import (
    RESULT,
    TEXT,
    ended,
    hand_back,
    hand_back_failure,
    outcome_of,
    start_task,
)

RESULT_ONE = TaskResult(summary="One sentence.", keywords=["x", "y", "z"])
RESULT_TWO = TaskResult(summary="Another one.", keywords=["p", "q", "r"])
CREATED_LOG = "task created {task_id}"
WARN = 13
SLOT_SETTLE_SECONDS = 0.25
OUTCOME_LOGS = (
    "task completed {task_id}",
    "task errored {task_id}",
    "task timed out {task_id}",
)
PROPAGATED = pytest.mark.filterwarnings(
    "ignore:Found propagated context:RuntimeWarning"
)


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


async def wait_for_worker_span(capfire: CaptureLogfire) -> None:
    for _ in range(500):
        if any(
            span.name.startswith("tool:process_task@")
            and span.attributes is not None
            and span.attributes.get("logfire.span_type") != "pending_span"
            for span in capfire.exporter.exported_spans
        ):
            return
        await asyncio.sleep(0.01)
    msg = "the worker span never finished"
    raise AssertionError(msg)


def conflicting_docket_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FASTMCP_DOCKET_URL", "redis://127.0.0.1:1/0")
    monkeypatch.setenv("FASTMCP_DOCKET_NAME", "shared")
    monkeypatch.setenv("FASTMCP_DOCKET_CONCURRENCY", "1")
    monkeypatch.setenv("FASTMCP_DOCKET_EXECUTION_TTL", "PT1S")
    monkeypatch.setenv("FASTMCP_DOCKET_REDELIVERY_TIMEOUT", "PT1S")
    monkeypatch.setenv("FASTMCP_DOCKET_PARENT_TASK_SPANS", "false")


def record_tasks_extensions(monkeypatch: pytest.MonkeyPatch) -> list[TasksExtension]:
    built: list[TasksExtension] = []

    def build(
        *,
        url: str,
        name: str,
        concurrency: int,
        execution_ttl: timedelta,
        redelivery_timeout: timedelta,
        parent_task_spans: bool,
    ) -> TasksExtension:
        extension = TasksExtension(
            url=url,
            name=name,
            concurrency=concurrency,
            execution_ttl=execution_ttl,
            redelivery_timeout=redelivery_timeout,
            parent_task_spans=parent_task_spans,
        )
        built.append(extension)
        return extension

    monkeypatch.setattr("mcp_harness.mcp_server.server.TasksExtension", build)
    return built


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
    async def test_exposes_exactly_the_task_tools(self) -> None:
        async with connect(create_server()) as client:
            tools = await client.list_tools()

        assert {tool.name for tool in tools} == {
            CREATE_TASK,
            GET_TASK,
            COMPLETE_TASK,
            PROCESS_TASK,
            FAIL_TASK,
        }
        assert len(tools) == 5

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
        assert task_created_from(occurrences[0]) == TaskCreated(
            task_id=first.task_id, description="Some text."
        )
        assert first.status == "pending"
        assert first.result is None
        assert first.description == "Some text."
        assert re.fullmatch(r"[0-9a-f]{32}", first.task_id)

    @pytest.mark.asyncio
    @PROPAGATED
    async def test_process_task_announces_itself_and_returns_the_handed_back_result(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect(
            create_server(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await hand_back(client, task.task_id)
            final = await ended(task)
            repeated = await hand_back(client, task.task_id)

        assert occurrence.event_id == task.task_id
        assert task_created_from(occurrence) == TaskCreated(
            task_id=task.task_id, description=TEXT
        )
        assert accepted.is_error is False
        assert final.status == "completed"
        assert outcome_of(final).structured_content == RESULT
        assert len(log_spans(capfire, "task completed {task_id}")) == 1
        assert repeated.is_error is True

    @pytest.mark.asyncio
    @PROPAGATED
    async def test_fail_task_ends_the_task_with_exactly_its_message(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with connect(
            create_server(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await hand_back_failure(client, task.task_id, "model refused")
            final = await ended(task)
            repeated = await hand_back_failure(client, task.task_id, "again")

        [log] = log_spans(capfire, "task errored {task_id}")
        assert occurrence.event_id == task.task_id
        assert accepted.is_error is False
        assert final.status == "completed"
        assert outcome_of(final).is_error is True
        assert outcome_of(final).text == "model refused"
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert log.attributes["logfire.level_num"] == WARN
        assert [span.name for span in error_records(capfire)] == [
            f"tools/call {FAIL_TASK}"
        ]
        assert [exception_types(span) for span in error_records(capfire)] == [[]]
        assert error_logs(caplog) == []
        assert repeated.is_error is True

    @pytest.mark.asyncio
    @PROPAGATED
    async def test_a_task_without_a_hand_back_ends_at_the_bound(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with connect(create_server(result_timeout_seconds=0.05)) as client:
            task = await start_task(client)
            final = await ended(task)
            late = await hand_back(client, task.task_id)

        [log] = log_spans(capfire, "task timed out {task_id}")
        assert final.status == "completed"
        assert outcome_of(final).is_error is True
        assert outcome_of(final).text == "no result within 0.05s"
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert log.attributes["logfire.level_num"] == WARN
        assert [exception_types(span) for span in error_records(capfire)] == [[]]
        assert error_logs(caplog) == []
        assert late.is_error is True

    @pytest.mark.asyncio
    @PROPAGATED
    async def test_a_cancelled_task_stops_waiting_and_emits_nothing_more(
        self, capfire: CaptureLogfire
    ) -> None:
        server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with connect(server) as client:
            started = await listen(client, TASK_CREATED)
            received = await listen(client, TASK_CREATED, count=2)
            task = await start_task(client)
            [first] = await asyncio.wait_for(started, EVENT_TIMEOUT)
            await task.cancel()
            await wait_for_worker_span(capfire)
            status = await task.status()
            late = await hand_back(client, task.task_id)
            sentinel_id = await create_task_id(client)
            occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)

        assert first.event_id == task.task_id
        assert status.status == "cancelled"
        assert late.is_error is True
        assert [o.event_id for o in occurrences] == [task.task_id, sentinel_id]
        for name in OUTCOME_LOGS:
            assert log_spans(capfire, name) == []

    @pytest.mark.asyncio
    @PROPAGATED
    async def test_a_task_is_logged_and_waiting_before_its_event_is_emitted(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        logged_at_emit: list[int] = []

        @final
        class RecordingEvents(EventsExtension):
            @override
            async def emit(
                self,
                payload: BaseModel,
                *,
                event_id: str | None = None,
                timestamp: datetime | None = None,
                meta: dict[str, JsonValue] | None = None,
            ) -> None:
                logged_at_emit.append(len(log_spans(capfire, CREATED_LOG)))
                await super().emit(
                    payload, event_id=event_id, timestamp=timestamp, meta=meta
                )

        monkeypatch.setattr(
            "mcp_harness.mcp_server.server.EventsExtension", RecordingEvents
        )
        server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED, count=2)
            _ = await create_task_id(client)
            task = await start_task(client)
            occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await hand_back(client, occurrences[1].event_id)
            _ = await ended(task)

        assert logged_at_emit == [1, 2]
        assert accepted.is_error is False

    @pytest.mark.asyncio
    @PROPAGATED
    async def test_each_server_keeps_its_own_tasks(self) -> None:
        async with (
            connect(create_server(result_timeout_seconds=EVENT_TIMEOUT)) as first,
            connect(create_server(result_timeout_seconds=EVENT_TIMEOUT)) as second,
        ):
            received = await listen(first, TASK_CREATED)
            task = await start_task(first)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            foreign = ToolTask(second, PROCESS_TASK, task.create_result)
            with pytest.raises(PROTOCOL_ERROR) as unknown:
                _ = await foreign.status()
            _ = await hand_back(first, task.task_id)
            _ = await ended(task)

        assert occurrence.event_id == task.task_id
        assert "-32602" in repr(unknown.value)
        assert f"Task {task.task_id} not found" in str(unknown.value)

    @pytest.mark.asyncio
    @PROPAGATED
    async def test_ignores_inherited_docket_settings(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conflicting_docket_environment(monkeypatch)
        built = record_tasks_extensions(monkeypatch)
        server = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        other = create_server(result_timeout_seconds=EVENT_TIMEOUT)
        async with connect(server) as client:
            received = await listen(client, TASK_CREATED)
            task = await start_task(client)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            _ = await hand_back(client, task.task_id)
            _ = await ended(task)

        [settings, other_settings] = [extension.docket_settings for extension in built]
        assert occurrence.event_id == task.task_id
        assert re.fullmatch(r"memory://[0-9a-f]{32}", settings.url)
        assert settings.name == settings.url.removeprefix("memory://")
        assert settings.name != other_settings.name
        assert settings.concurrency == 10
        assert settings.execution_ttl == EXECUTION_TTL
        assert settings.redelivery_timeout == REDELIVERY_TIMEOUT
        assert REDELIVERY_TIMEOUT > EXECUTION_TTL
        assert settings.parent_task_spans is True
        assert task.create_result.ttl_ms == 900_000
        assert other is not server

    @pytest.mark.asyncio
    @PROPAGATED
    async def test_an_eleventh_task_waits_for_a_free_slot(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        conflicting_docket_environment(monkeypatch)
        async with connect(
            create_server(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            first_ten = await listen(client, TASK_CREATED, count=10)
            all_eleven = await listen(client, TASK_CREATED, count=11)
            tasks = [await start_task(client) for _ in range(10)]
            announced = await asyncio.wait_for(first_ten, EVENT_TIMEOUT)
            eleventh = await start_task(client)
            await asyncio.sleep(SLOT_SETTLE_SECONDS)
            queued = await eleventh.status()
            announced_early = all_eleven.done()
            not_waiting = await hand_back(client, eleventh.task_id)
            _ = await hand_back(client, tasks[0].task_id)
            occurrences = await asyncio.wait_for(all_eleven, EVENT_TIMEOUT)
            for task in [*tasks[1:], eleventh]:
                _ = await hand_back(client, task.task_id)

        assert len(announced) == 10
        assert queued.status == "working"
        assert announced_early is False
        assert not_waiting.is_error is True
        assert occurrences[10].event_id == eleventh.task_id

    @pytest.mark.asyncio
    async def test_process_task_runs_only_as_an_mcp_task(self) -> None:
        server = create_server()
        legacy = Client(FastMCPTransport(server), mode="legacy")

        async with legacy:
            with pytest.raises(PROTOCOL_ERROR) as refused:
                _ = await legacy.call_tool(
                    PROCESS_TASK, process_task_arguments("Some text.")
                )
        tool = await server.get_tool(PROCESS_TASK)
        assert tool is not None
        with pytest.raises(ToolError) as direct:
            _ = await tool.run(process_task_arguments("Some text."))

        assert "-32021" in repr(refused.value)
        assert str(direct.value) == "process_task runs only as an MCP Task"

    @pytest.mark.asyncio
    async def test_create_task_logs_the_creation(self, capfire: CaptureLogfire) -> None:
        async with connect(create_server()) as client:
            task = task_from_result(
                await client.call_tool(CREATE_TASK, create_task_arguments("Some text."))
            )

        [log] = log_spans(capfire, CREATED_LOG)
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert "source" not in log.attributes
        assert log.attributes["logfire.msg"] == f"task created {task.task_id}"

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
    @pytest.mark.parametrize(
        ("tool", "arguments"),
        [
            (COMPLETE_TASK, complete_task_arguments("nope", RESULT_ONE)),
            (FAIL_TASK, fail_task_arguments("nope", "message")),
        ],
        ids=["complete_task", "fail_task"],
    )
    async def test_handing_back_an_unknown_task_is_a_tool_error_result(
        self,
        tool: str,
        arguments: dict[str, JsonValue],
        capfire: CaptureLogfire,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        async with connect(create_server()) as client:
            with pytest.raises(ToolError) as raised:
                _ = await client.call_tool(tool, arguments)

        span = server_span(capfire, f"tools/call {tool}")
        assert str(raised.value) == "task nope is not waiting"
        assert exception_types(span) == []
        assert error_logs(caplog) == []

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
