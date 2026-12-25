import asyncio
import re
from collections.abc import Sequence
from typing import final, override

import pytest
from fastmcp import FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.skills import Skill
from fastmcp.tools import Tool, ToolResult
from fastmcp_events import EventOccurrence, EventsExtension, models
from fastmcp_tasks.client import ToolTask
from mcp.types import CallToolRequestParams, ListToolsRequest
from pydantic import BaseModel, JsonValue, ValidationError

from mcp_harness.contract import (
    ANALYZE_TEXT,
    CLAIM_WORK,
    PROOFREADING,
    REPORT_FAILURE,
    SUBMIT_RESULT,
    TRANSLATION,
    WORK_AVAILABLE,
    WORK_CANCELLED,
    WORK_COMPLETED,
    WORK_FAILED,
    Instructions,
    Payload,
    Refusal,
    Step,
    StepId,
    Subscription,
    TaskCancelled,
    TaskClaim,
    TaskCompleted,
    TaskCreated,
    TaskFailed,
    TaskResult,
    TaskStatus,
    Translation,
)
from mcp_harness.contract.upstream.tasks import ToolCall
from mcp_harness.mcp_server import Instance
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    collect,
    connect,
    listen,
    wait_until_active,
)
from tests.support.server_agent import TASK_SKILL
from tests.support.tasks import ended, hand_back, outcome_of

GRANTED: dict[str, JsonValue] = {"outcome": "granted"}
MAYBE: dict[str, JsonValue] = {"outcome": "maybe"}
RESULT = TaskResult(summary="One sentence.", keywords=["a", "b", "c"])


def skill_document(body: str) -> str:
    return f"---\nname: {TASK_SKILL}\ndescription: Summarize.\n---\n{body}"


class Unrelated(BaseModel):
    other: str


Ending = TaskCompleted | TaskFailed | TaskCancelled
ENDINGS = [
    (WORK_COMPLETED, TaskCompleted),
    (WORK_FAILED, TaskFailed),
    (WORK_CANCELLED, TaskCancelled),
]


class EmptyDescription(BaseModel):
    task_id: str
    description: str = ""


class RawResult(BaseModel):
    summary: str
    keywords: list[str]


class Schema(BaseModel):
    properties: dict[str, dict[str, JsonValue]]
    required: list[str]


class Listed(BaseModel):
    payload_schema: Schema


async def emit_and_receive(payload: BaseModel, event_type: str) -> EventOccurrence:
    server: FastMCP[None] = FastMCP("events")
    events = EventsExtension()
    server.add_extension(events)
    _ = events.event(event_type)(type(payload))
    async with connect(server) as client:
        received = await listen(client, event_type)
        await events.emit(payload, event_id="t")
        occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)
    return occurrences[0]


async def started_tasks(client: InMemoryClient, count: int) -> list[ToolTask]:
    return [
        await ToolCall.start(client, ANALYZE_TEXT, Payload.process(f"text {index}"))
        for index in range(count)
    ]


async def handed_back(client: InMemoryClient, tasks: list[ToolTask]) -> None:
    for task in tasks:
        _ = await hand_back(client, task.task_id)
        _ = await ended(task)


class TestOpen:
    @pytest.mark.asyncio
    async def test_resumes_after_the_given_cursor(self) -> None:
        async with connect(Instance.create()) as client:
            first_subscription = Subscription.open(client, WORK_AVAILABLE)
            first_received = asyncio.create_task(collect(first_subscription, 1))
            await wait_until_active(first_subscription)
            [first] = await started_tasks(client, 1)
            seen = await asyncio.wait_for(first_received, EVENT_TIMEOUT)
            [second] = await started_tasks(client, 1)

            resumed = Subscription.open(
                client, WORK_AVAILABLE, cursor=first_subscription.cursor
            )
            occurrences = await asyncio.wait_for(collect(resumed, 1), EVENT_TIMEOUT)
            await handed_back(client, [first, second])

        assert [occurrence.event_id for occurrence in seen] == [first.task_id]
        assert [occurrence.event_id for occurrence in occurrences] == [second.task_id]


class TestProcess:
    @pytest.mark.asyncio
    async def test_are_accepted_by_the_analyze_text_tool(self) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, WORK_AVAILABLE)
            task = await ToolCall.start(
                client, ANALYZE_TEXT, Payload.process("Some text.")
            )
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            _ = await hand_back(client, task.task_id)
            _ = await ended(task)

        assert TaskCreated.parse(occurrence) == TaskCreated(
            task_id=task.task_id, description="Some text."
        )


class TestFail:
    @pytest.mark.asyncio
    async def test_are_accepted_by_the_report_failure_tool(self) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, WORK_AVAILABLE)
            task = await ToolCall.start(
                client, ANALYZE_TEXT, Payload.process("Some text.")
            )
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await client.call_tool(
                REPORT_FAILURE, Payload.fail(task.task_id, "no way")
            )
            final = await ended(task)

        assert occurrence.event_id == task.task_id
        assert accepted.is_error is False
        assert outcome_of(final).is_error is True
        assert outcome_of(final).text == "no way"


class TestComplete:
    @pytest.mark.asyncio
    async def test_complete_the_task_with_the_result(self) -> None:
        async with connect(
            Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, WORK_AVAILABLE)
            [task] = await started_tasks(client, 1)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await client.call_tool(
                SUBMIT_RESULT, Payload.complete(task.task_id, RESULT, "worker-a")
            )
            final = await ended(task)

        assert occurrence.event_id == task.task_id
        assert accepted.is_error is False
        assert outcome_of(final).structured_content == RESULT

    def test_complete_a_step_with_its_translation(self) -> None:
        payload = Payload.complete("id", Translation(translation="Ein Text."), "a")

        assert payload == {
            "task_id": "id",
            "result": {"translation": "Ein Text."},
            "claimant": "a",
        }


@final
class AnswerClaims(Middleware):
    def __init__(self, answer: ToolResult) -> None:
        self._answer = answer

    @override
    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        if context.message.name == CLAIM_WORK:
            return self._answer
        return await call_next(context)


@final
class StallListings(Middleware):
    def __init__(self) -> None:
        self.listings = 0
        self.stalling = False

    @override
    async def on_list_tools(
        self,
        context: MiddlewareContext[ListToolsRequest],
        call_next: CallNext[ListToolsRequest, Sequence[Tool]],
    ) -> Sequence[Tool]:
        if self.stalling:
            self.listings += 1
            await asyncio.sleep(EVENT_TIMEOUT)
        return await call_next(context)


class TestAsk:
    @pytest.mark.asyncio
    async def test_reads_the_grant_without_fetching_the_tool_listing(self) -> None:
        instance = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        listings = StallListings()
        instance.add_middleware(listings)
        async with connect(instance) as client:
            received = await listen(client, WORK_AVAILABLE)
            [task] = await started_tasks(client, 1)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            async with connect(instance) as claimer:
                listings.stalling = True
                async with asyncio.timeout(1.0):
                    claim = await TaskClaim.ask(
                        claimer, task.task_id, "worker-a", seconds=EVENT_TIMEOUT
                    )
                listings.stalling = False
            _ = await hand_back(client, task.task_id, claimant="worker-a")
            _ = await ended(task)

        assert occurrence.event_id == task.task_id
        assert claim == TaskClaim(outcome="granted")
        assert listings.listings == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "answer",
        [
            ToolResult(content="no", structured_content=GRANTED, is_error=True),
            ToolResult(structured_content=MAYBE),
        ],
        ids=["tool-error", "malformed"],
    )
    async def test_rejects_an_answer_that_is_no_claim(self, answer: ToolResult) -> None:
        instance = Instance.create()
        instance.add_middleware(AnswerClaims(answer))
        async with connect(instance) as client:
            with pytest.raises(ValidationError):
                _ = await TaskClaim.ask(client, "t1", "worker-a", seconds=EVENT_TIMEOUT)


class TestText:
    @pytest.mark.parametrize(
        ("refusal", "text"),
        [
            (Refusal.NOT_WAITING, "task a1 is not waiting"),
            (Refusal.CLAIMED_BY_ANOTHER, "task a1 is claimed by another worker"),
            (Refusal.ANONYMOUS, "task a1 is missing a worker id"),
            (Refusal.EXCLUDED, "task a1 is not open to this worker"),
            (
                Refusal.MISMATCHED,
                "task a1 is waiting for another kind of result",
            ),
        ],
    )
    def test_names_the_task_and_the_reason(self, refusal: Refusal, text: str) -> None:
        assert refusal.text("a1") == text


class TestRecognises:
    @pytest.mark.parametrize("refusal", Refusal)
    def test_recognises_the_text_of_each_refusal(self, refusal: Refusal) -> None:
        assert Refusal.recognises(refusal.text("a1"), "a1")

    @pytest.mark.parametrize(
        "text",
        [
            "Unknown tool: report_failure",
            "task a2 is not waiting",
            "task a1 is not waiting yet",
        ],
        ids=["unrelated", "other-task", "longer"],
    )
    def test_does_not_recognise_another_text(self, text: str) -> None:
        assert not Refusal.recognises(text, "a1")


class TestPattern:
    @pytest.mark.parametrize("refusal", Refusal)
    def test_matches_each_refusal_of_any_task(self, refusal: Refusal) -> None:
        assert re.fullmatch(Refusal.pattern(), refusal.text("a1"))

    @pytest.mark.parametrize(
        "text",
        ["Unknown tool: report_failure", "task a1 is not waiting yet"],
        ids=["unrelated", "longer"],
    )
    def test_does_not_match_another_text(self, text: str) -> None:
        assert not re.fullmatch(Refusal.pattern(), text)


class TestTranslate:
    def test_builds_the_translate_text_arguments(self) -> None:
        assert Payload.translate("Some text.", "German") == {
            "text": "Some text.",
            "language": "German",
        }


class TestClaim:
    def test_builds_the_claim_work_arguments(self) -> None:
        assert Payload.claim("t1", "worker-a") == {
            "task_id": "t1",
            "claimant": "worker-a",
        }


class TestParse:
    @pytest.mark.asyncio
    async def test_the_listed_payload_schema_names_its_fields(self) -> None:
        server: FastMCP[None] = FastMCP("events")
        events = EventsExtension()
        server.add_extension(events)
        _ = events.event(WORK_AVAILABLE)(TaskCreated)
        async with connect(server) as client:
            listed = await client.session.send_request(
                models.ListEventsRequest(params=models.ListEventsParams()),
                models.ListEventsResult,
            )

        [event] = [each for each in listed.events if each.name == WORK_AVAILABLE]
        raw = event.model_dump_json(include={"payload_schema"})
        schema = Listed.model_validate_json(raw).payload_schema
        properties = schema.properties
        assert sorted(properties) == [
            "description",
            "draft",
            "language",
            "step",
            "task_id",
        ]
        assert schema.required == ["task_id", "description"]
        assert properties["task_id"]["type"] == "string"
        assert properties["description"]["type"] == "string"

    @pytest.mark.asyncio
    async def test_a_created_task_carries_its_id_and_description(self) -> None:
        occurrence = await emit_and_receive(
            TaskCreated(task_id="t", description="Some text."), WORK_AVAILABLE
        )

        assert occurrence.model_dump_json(include={"data"}) == (
            '{"data":{"task_id":"t","description":"Some text."}}'
        )

    @pytest.mark.asyncio
    async def test_a_proofreading_step_carries_its_language_and_draft(self) -> None:
        created = TaskCreated(
            task_id="t:proofreading",
            description="Some text.",
            step=PROOFREADING,
            language="German",
            draft="Ein Text.",
        )

        occurrence = await emit_and_receive(created, WORK_AVAILABLE)

        assert TaskCreated.parse(occurrence) == created
        assert occurrence.model_dump_json(include={"data"}) == (
            '{"data":{"task_id":"t:proofreading","description":"Some text.",'
            '"step":"proofreading","language":"German","draft":"Ein Text."}}'
        )

    @pytest.mark.parametrize(
        ("step", "language"),
        [(TRANSLATION, None), (PROOFREADING, None), (PROOFREADING, "German")],
        ids=["no language", "nothing", "no draft"],
    )
    def test_rejects_a_step_without_its_input(
        self, step: Step, language: str | None
    ) -> None:
        with pytest.raises(ValidationError):
            _ = TaskCreated(
                task_id="t", description="Some text.", step=step, language=language
            )

    @pytest.mark.asyncio
    async def test_rejects_an_empty_description(self) -> None:
        occurrence = await emit_and_receive(
            EmptyDescription(task_id="t"), WORK_AVAILABLE
        )

        with pytest.raises(ValidationError):
            _ = TaskCreated.parse(occurrence)

    @pytest.mark.asyncio
    async def test_rejects_data_that_is_not_a_task_created_payload(self) -> None:
        occurrence = await emit_and_receive(Unrelated(other="x"), "other.event")

        with pytest.raises(ValidationError):
            _ = TaskCreated.parse(occurrence)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("event_type", "payload_type"), ENDINGS)
    async def test_reads_the_task_of_an_ending_occurrence(
        self, event_type: str, payload_type: type[Ending]
    ) -> None:
        payload = payload_type(task_id="t")
        occurrence = await emit_and_receive(payload, event_type)

        assert payload_type.parse(occurrence) == payload

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("event_type", "payload_type"), ENDINGS)
    async def test_rejects_an_ending_without_a_task(
        self, event_type: str, payload_type: type[Ending]
    ) -> None:
        occurrence = await emit_and_receive(Unrelated(other="x"), event_type)

        with pytest.raises(ValidationError):
            _ = payload_type.parse(occurrence)


class TestProofreading:
    def test_names_the_proofreading_after_its_translation(self) -> None:
        assert StepId.proofreading("abc") == "abc:proofreading"


class TestParent:
    def test_names_the_translation_of_a_proofreading(self) -> None:
        assert StepId.parent("abc:proofreading") == "abc"

    def test_leaves_the_id_of_a_translation_as_it_is(self) -> None:
        assert StepId.parent("abc") == "abc"


class TestRead:
    @pytest.mark.parametrize("newline", ["\n", "\r\n"], ids=["lf", "crlf"])
    def test_strips_the_frontmatter(self, newline: str) -> None:
        document = skill_document("\nDo it.\nThen stop.\n").replace("\n", newline)
        skill = Skill.from_files({"SKILL.md": document})

        assert Instructions.read(skill) == "Do it.\nThen stop."

    @pytest.mark.parametrize(
        "separator", ["\f", "\u2028"], ids=["form-feed", "line-separator"]
    )
    def test_keeps_other_line_boundaries(self, separator: str) -> None:
        body = f"Do it.{separator}Then stop."
        skill = Skill.from_files({"SKILL.md": skill_document(body)})

        assert Instructions.read(skill) == body

    @pytest.mark.parametrize("body", ["", "\n \r\n\n"], ids=["none", "blank"])
    def test_rejects_a_skill_without_instructions(self, body: str) -> None:
        skill = Skill.from_files({"SKILL.md": skill_document(body)})

        with pytest.raises(ValueError, match="'task-processing' has no instructions"):
            _ = Instructions.read(skill)


class TestOutcome:
    def test_a_completed_result_without_an_error_stays_completed(self) -> None:
        answer = TaskStatus.model_validate_json(
            '{"status":"completed","result":{"isError":false}}'
        )

        outcome = answer.outcome()

        assert outcome == "completed"

    def test_a_completed_tool_error_counts_as_failure(self) -> None:
        answer = TaskStatus.model_validate_json(
            '{"status":"completed","result":{"isError":true}}'
        )

        outcome = answer.outcome()

        assert outcome == "failed"

    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            ("input_required", "working"),
            ("working", "working"),
            ("failed", "failed"),
            ("cancelled", "cancelled"),
            ("completed", "completed"),
        ],
    )
    def test_the_outcome_without_a_tool_result(
        self, status: str, expected: str
    ) -> None:
        payload: dict[str, str] = {"status": status}
        answer = TaskStatus.model_validate(payload)

        outcome = answer.outcome()

        assert outcome == expected


class TestToolError:
    def test_a_completed_tool_error_supplies_the_failure_details(self) -> None:
        answer = TaskStatus.model_validate_json(
            '{"status":"completed","result":{"isError":true}}'
        )

        error = answer.tool_error

        assert error is not None
        assert error is answer.result
