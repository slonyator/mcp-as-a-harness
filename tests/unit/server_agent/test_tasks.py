"""Task processing against in-memory servers running process_task as MCP Tasks."""

import pytest
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.util.types import AttributeValue
from pydantic import JsonValue

from mcp_harness.contract import COMPLETE_TASK, SKILL_URI, TaskResult
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.server import SKILLS_DIR
from tests.conftest import EVENT_TIMEOUT
from tests.spans import ERROR_LEVEL, error_records, exception_types, logs
from tests.support.client import WARN
from tests.support.server_agent import (
    RESULT,
    RecordingModel,
    connect_agent,
    created_occurrences,
)
from tests.support.tasks import ended, hand_back, outcome_of

SHIPPED_BODY = (
    (SKILLS_DIR / "task-processing" / "SKILL.md")
    .read_text(encoding="utf-8")
    .split("\n---\n", 1)[1]
    .strip()
)
EARLIER = TaskResult(summary="Done earlier.", keywords=["x", "y", "z"])


def attribute(span: ReadableSpan, key: str) -> AttributeValue | None:
    assert span.attributes is not None
    return span.attributes.get(key)


def server() -> FastMCP[None]:
    return create_server(result_timeout_seconds=EVENT_TIMEOUT)


def refusing_server() -> FastMCP[None]:
    """A server whose complete_task refuses every hand-back with a tool error."""
    mcp = server()
    mcp.remove_tool(COMPLETE_TASK)

    def complete_task(task_id: str, result: TaskResult) -> None:
        _ = (task_id, result)
        msg = "refused for test"
        raise ToolError(msg)

    _ = mcp.add_tool(complete_task)
    return mcp


def templates(capfire: CaptureLogfire) -> list[str]:
    return [
        str(attribute(span, "logfire.msg_template"))
        for span in capfire.exporter.exported_spans
        if attribute(span, "logfire.span_type") in {"log", "span"}
        and str(attribute(span, "logfire.msg_template")).startswith(
            ("event received", "skill loaded", "agent run", "task ", "hand-back")
        )
    ]


class TestProcess:
    @pytest.mark.asyncio
    async def test_hands_the_result_back_with_the_skill_body(
        self, capfire: CaptureLogfire
    ) -> None:
        model = RecordingModel()
        async with connect_agent(server()) as client:
            [(occurrence, task)] = await created_occurrences(
                client, ["Some text to summarize."]
            )
            await model.agent().process(client, occurrence)
            outcome = outcome_of(await ended(task))
        assert model.instructions == [SHIPPED_BODY]
        assert model.prompts == ["Some text to summarize."]
        assert not outcome.is_error
        assert outcome.structured_content == RESULT
        assert templates(capfire) == [
            "task created {task_id}",
            "event received {event_type} {task_id}",
            "skill loaded {skill_uri} for {task_id}",
            "agent run {task_id}",
            "task completed {task_id}",
        ]

    @pytest.mark.asyncio
    async def test_logs_the_skill_and_the_run(self, capfire: CaptureLogfire) -> None:
        async with connect_agent(server()) as client:
            [(occurrence, _)] = await created_occurrences(client, ["Log me."])
            await RecordingModel().agent().process(client, occurrence)
        task_id = occurrence.event_id
        [loaded] = logs(capfire, "skill loaded {skill_uri} for {task_id}")
        assert (
            attribute(loaded, "logfire.msg")
            == f"skill loaded {SKILL_URI} for {task_id}"
        )
        assert attribute(loaded, "task_id") == task_id
        [run] = logs(capfire, "agent run {task_id}")
        assert attribute(run, "logfire.span_type") == "span"
        assert attribute(run, "logfire.msg") == f"agent run {task_id}"
        assert attribute(run, "task_id") == task_id

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("error", "text"),
        [
            (RuntimeError("model unavailable"), "model unavailable"),
            (RuntimeError(), "RuntimeError"),
        ],
        ids=["message", "empty"],
    )
    async def test_a_failed_run_is_handed_back_as_a_failure(
        self, capfire: CaptureLogfire, error: RuntimeError, text: str
    ) -> None:
        model = RecordingModel(fail_on="Will fail.", error=error)
        async with connect_agent(server()) as client:
            [(occurrence, task)] = await created_occurrences(client, ["Will fail."])
            await model.agent().process(client, occurrence)
            outcome = outcome_of(await ended(task))
        assert outcome.is_error
        assert outcome.text == text
        [failed] = logs(capfire, "task failed {task_id}")
        assert attribute(failed, "task_id") == occurrence.event_id
        assert attribute(failed, "logfire.level_num") == ERROR_LEVEL
        assert exception_types(failed) == ["RuntimeError"]
        [errored] = logs(capfire, "task errored {task_id}")
        assert attribute(errored, "logfire.level_num") == WARN
        assert not [name for name in templates(capfire) if name.startswith("hand-back")]

    @pytest.mark.asyncio
    async def test_a_malformed_event_is_handed_back_as_a_failure(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect_agent(server()) as client:
            [(occurrence, task)] = await created_occurrences(client, ["Malformed."])
            update: dict[str, JsonValue] = {"data": {}}
            malformed = occurrence.model_copy(update=update)
            await RecordingModel().agent().process(client, malformed)
            outcome = outcome_of(await ended(task))
        [failed] = logs(capfire, "task failed {task_id}")
        assert attribute(failed, "task_id") == occurrence.event_id
        assert outcome.is_error

    @pytest.mark.asyncio
    async def test_a_rejected_hand_back_is_a_warning(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect_agent(server()) as client:
            [(occurrence, task)] = await created_occurrences(client, ["Twice."])
            _ = await hand_back(client, occurrence.event_id, EARLIER)
            await RecordingModel().agent().process(client, occurrence)
            outcome = outcome_of(await ended(task))
        task_id = occurrence.event_id
        [rejected] = logs(capfire, "hand-back rejected {task_id}")
        assert attribute(rejected, "logfire.level_num") == WARN
        assert attribute(rejected, "task_id") == task_id
        assert attribute(rejected, "reason") == f"task {task_id} is not waiting"
        assert outcome.structured_content == EARLIER
        assert [
            span
            for span in error_records(capfire)
            if attribute(span, "logfire.span_type") == "log"
        ] == []

    @pytest.mark.asyncio
    async def test_another_tool_error_on_a_hand_back_stays_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        async with connect_agent(refusing_server()) as client:
            [(occurrence, _)] = await created_occurrences(client, ["Refused."])
            await RecordingModel().agent().process(client, occurrence)
        [errored] = logs(capfire, "hand-back errored {task_id}")
        assert attribute(errored, "logfire.level_num") == ERROR_LEVEL
        assert attribute(errored, "task_id") == occurrence.event_id
        assert attribute(errored, "reason") == "refused for test"
        assert logs(capfire, "hand-back rejected {task_id}") == []
