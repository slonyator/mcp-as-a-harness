import asyncio

import pytest
from fastmcp import FastMCP
from fastmcp.client.client import CallToolResult
from fastmcp.skills import Skill
from fastmcp_events import EventOccurrence, EventsExtension
from fastmcp_tasks.client import call_tool_task
from pydantic import BaseModel, TypeAdapter, ValidationError

from mcp_harness.contract import (
    COMPLETE_TASK,
    CREATE_TASK,
    FAIL_TASK,
    GET_TASK,
    PROCESS_TASK,
    SKILL_NAME,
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
    skill_instructions,
    subscribe,
    task_completed_from,
    task_created_from,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    collect,
    connect,
    listen,
    wait_until_active,
)
from tests.support.tasks import ended, hand_back, outcome_of

RESULT = TaskResult(summary="One sentence.", keywords=["a", "b", "c"])
PROPAGATED = pytest.mark.filterwarnings(
    "ignore:Found propagated context:RuntimeWarning"
)
TOOL_RESULT = TypeAdapter(CallToolResult)


class Unrelated(BaseModel):
    other: str


class EmptyDescription(BaseModel):
    task_id: str
    description: str = ""


def tool_result(structured: str) -> CallToolResult:
    return TOOL_RESULT.validate_json(
        f'{{"content": [], "meta": null, "structured_content": {structured}}}'
    )


def task_json(
    *, description: str = "d", status: str = "pending", result: str = "null"
) -> str:
    return (
        f'{{"task_id": "t", "description": "{description}", '
        f'"status": "{status}", "result": {result}}}'
    )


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


async def task_created_ids(client: InMemoryClient, count: int) -> list[str]:
    ids: list[str] = []
    for index in range(count):
        task = task_from_result(
            await client.call_tool(CREATE_TASK, create_task_arguments(f"text {index}"))
        )
        ids.append(task.task_id)
    return ids


class TestSubscribe:
    @pytest.mark.asyncio
    async def test_delivers_events_emitted_after_subscribing(self) -> None:
        async with connect(create_server()) as client:
            subscription = subscribe(client, TASK_CREATED)
            received = asyncio.create_task(collect(subscription, 2))
            await wait_until_active(subscription)
            [first, second] = await task_created_ids(client, 2)
            occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)

        assert [occurrence.event_id for occurrence in occurrences] == [first, second]

    @pytest.mark.asyncio
    async def test_resumes_after_the_given_cursor(self) -> None:
        async with connect(create_server()) as client:
            first_subscription = subscribe(client, TASK_CREATED)
            first_received = asyncio.create_task(collect(first_subscription, 1))
            await wait_until_active(first_subscription)
            [first] = await task_created_ids(client, 1)
            seen = await asyncio.wait_for(first_received, EVENT_TIMEOUT)
            [second] = await task_created_ids(client, 1)

            resumed = subscribe(client, TASK_CREATED, cursor=first_subscription.cursor)
            occurrences = await asyncio.wait_for(collect(resumed, 1), EVENT_TIMEOUT)

        assert [occurrence.event_id for occurrence in seen] == [first]
        assert [occurrence.event_id for occurrence in occurrences] == [second]


class TestCreateTaskArguments:
    @pytest.mark.asyncio
    async def test_are_accepted_by_the_create_task_tool(self) -> None:
        async with connect(create_server()) as client:
            task = task_from_result(
                await client.call_tool(CREATE_TASK, create_task_arguments("Some text."))
            )

        assert task.description == "Some text."


class TestProcessTaskArguments:
    @pytest.mark.asyncio
    @PROPAGATED
    async def test_are_accepted_by_the_process_task_tool(self) -> None:
        async with connect(
            create_server(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            task = await call_tool_task(
                client, PROCESS_TASK, process_task_arguments("Some text.")
            )
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            _ = await hand_back(client, task.task_id)
            _ = await ended(task)

        assert task_created_from(occurrence) == TaskCreated(
            task_id=task.task_id, description="Some text."
        )


class TestFailTaskArguments:
    @pytest.mark.asyncio
    @PROPAGATED
    async def test_are_accepted_by_the_fail_task_tool(self) -> None:
        async with connect(
            create_server(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            task = await call_tool_task(
                client, PROCESS_TASK, process_task_arguments("Some text.")
            )
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await client.call_tool(
                FAIL_TASK, fail_task_arguments(task.task_id, "no way")
            )
            final = await ended(task)

        assert occurrence.event_id == task.task_id
        assert accepted.is_error is False
        assert outcome_of(final).is_error is True
        assert outcome_of(final).text == "no way"


class TestGetTaskArguments:
    @pytest.mark.asyncio
    async def test_select_the_task_to_fetch(self) -> None:
        async with connect(create_server()) as client:
            [task_id] = await task_created_ids(client, 1)
            task = task_from_result(
                await client.call_tool(GET_TASK, get_task_arguments(task_id))
            )

        assert task.task_id == task_id


class TestCompleteTaskArguments:
    @pytest.mark.asyncio
    async def test_complete_the_task_with_the_result(self) -> None:
        async with connect(create_server()) as client:
            [task_id] = await task_created_ids(client, 1)
            task = task_from_result(
                await client.call_tool(
                    COMPLETE_TASK, complete_task_arguments(task_id, RESULT)
                )
            )

        assert task.status == "completed"
        assert task.result == RESULT


class TestTaskCreatedFrom:
    @pytest.mark.asyncio
    async def test_reads_the_payload_of_a_task_created_occurrence(self) -> None:
        payload = TaskCreated(task_id="t", description="Some text.")
        occurrence = await emit_and_receive(payload, TASK_CREATED)

        assert task_created_from(occurrence) == payload

    @pytest.mark.asyncio
    async def test_rejects_an_empty_description(self) -> None:
        occurrence = await emit_and_receive(EmptyDescription(task_id="t"), TASK_CREATED)

        with pytest.raises(ValidationError):
            _ = task_created_from(occurrence)

    @pytest.mark.asyncio
    async def test_rejects_data_that_is_not_a_task_created_payload(self) -> None:
        occurrence = await emit_and_receive(Unrelated(other="x"), "other.event")

        with pytest.raises(ValidationError):
            _ = task_created_from(occurrence)


class TestTaskCompletedFrom:
    @pytest.mark.asyncio
    async def test_reads_the_payload_of_a_task_completed_occurrence(self) -> None:
        occurrence = await emit_and_receive(TaskCompleted(task_id="t"), TASK_COMPLETED)

        assert task_completed_from(occurrence) == TaskCompleted(task_id="t")

    @pytest.mark.asyncio
    async def test_rejects_data_that_is_not_a_task_completed_payload(self) -> None:
        occurrence = await emit_and_receive(Unrelated(other="x"), "other.event")

        with pytest.raises(ValidationError):
            _ = task_completed_from(occurrence)


class TestTaskFromResult:
    def test_reads_a_pending_task(self) -> None:
        task = task_from_result(tool_result(task_json()))

        assert (task.task_id, task.status, task.result) == ("t", "pending", None)

    def test_reads_a_completed_task_with_its_result(self) -> None:
        keywords = '["a", "b", "c"]'
        result = f'{{"summary": "One sentence.", "keywords": {keywords}}}'

        task = task_from_result(
            tool_result(task_json(status="completed", result=result))
        )

        assert task.result == RESULT

    def test_rejects_a_result_without_content(self) -> None:
        with pytest.raises(ValidationError):
            _ = task_from_result(tool_result("null"))

    def test_rejects_an_empty_description(self) -> None:
        with pytest.raises(ValidationError):
            _ = task_from_result(tool_result(task_json(description="")))

    def test_rejects_a_completed_task_without_a_result(self) -> None:
        with pytest.raises(ValidationError, match="exactly when"):
            _ = task_from_result(tool_result(task_json(status="completed")))

    def test_rejects_a_pending_task_with_a_result(self) -> None:
        result = '{"summary": "s", "keywords": ["a", "b", "c"]}'

        with pytest.raises(ValidationError, match="exactly when"):
            _ = task_from_result(tool_result(task_json(result=result)))

    @pytest.mark.parametrize(
        "keywords",
        ['["a", "b"]', '["a", "b", "c", "d"]', '["a", "", "c"]', "[]"],
    )
    def test_rejects_a_result_without_exactly_three_keywords(
        self, keywords: str
    ) -> None:
        result = f'{{"summary": "s", "keywords": {keywords}}}'

        with pytest.raises(ValidationError):
            _ = task_from_result(
                tool_result(task_json(status="completed", result=result))
            )

    def test_rejects_a_result_with_an_empty_summary(self) -> None:
        result = '{"summary": "", "keywords": ["a", "b", "c"]}'

        with pytest.raises(ValidationError):
            _ = task_from_result(
                tool_result(task_json(status="completed", result=result))
            )


class TestSkillInstructions:
    def test_strips_the_frontmatter(self) -> None:
        frontmatter = f"---\nname: {SKILL_NAME}\ndescription: Summarize.\n---\n"
        skill = Skill.from_files({"SKILL.md": f"{frontmatter}\nDo it.\n"})

        assert skill_instructions(skill) == "Do it."
