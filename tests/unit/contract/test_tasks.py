import asyncio

import pytest
from fastmcp import FastMCP
from fastmcp.skills import Skill
from fastmcp_events import EventOccurrence, EventsExtension
from fastmcp_tasks.client import ToolTask
from pydantic import BaseModel, ValidationError

from mcp_harness.contract import (
    COMPLETE_TASK,
    FAIL_TASK,
    PROCESS_TASK,
    SKILL_NAME,
    TASK_CREATED,
    TaskCreated,
    TaskResult,
    complete_task_arguments,
    fail_task_arguments,
    process_task_arguments,
    skill_instructions,
    subscribe,
    task_created_from,
)
from mcp_harness.contract.upstream.tasks import call_tool_task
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


class Unrelated(BaseModel):
    other: str


class EmptyDescription(BaseModel):
    task_id: str
    description: str = ""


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
        await call_tool_task(
            client, PROCESS_TASK, process_task_arguments(f"text {index}")
        )
        for index in range(count)
    ]


async def handed_back(client: InMemoryClient, tasks: list[ToolTask]) -> None:
    for task in tasks:
        _ = await hand_back(client, task.task_id)
        _ = await ended(task)


class TestSubscribe:
    @pytest.mark.asyncio
    async def test_delivers_events_emitted_after_subscribing(self) -> None:
        async with connect(create_server()) as client:
            subscription = subscribe(client, TASK_CREATED)
            received = asyncio.create_task(collect(subscription, 2))
            await wait_until_active(subscription)
            tasks = await started_tasks(client, 2)
            occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)
            await handed_back(client, tasks)

        assert [occurrence.event_id for occurrence in occurrences] == [
            task.task_id for task in tasks
        ]

    @pytest.mark.asyncio
    async def test_resumes_after_the_given_cursor(self) -> None:
        async with connect(create_server()) as client:
            first_subscription = subscribe(client, TASK_CREATED)
            first_received = asyncio.create_task(collect(first_subscription, 1))
            await wait_until_active(first_subscription)
            [first] = await started_tasks(client, 1)
            seen = await asyncio.wait_for(first_received, EVENT_TIMEOUT)
            [second] = await started_tasks(client, 1)

            resumed = subscribe(client, TASK_CREATED, cursor=first_subscription.cursor)
            occurrences = await asyncio.wait_for(collect(resumed, 1), EVENT_TIMEOUT)
            await handed_back(client, [first, second])

        assert [occurrence.event_id for occurrence in seen] == [first.task_id]
        assert [occurrence.event_id for occurrence in occurrences] == [second.task_id]


class TestProcessTaskArguments:
    @pytest.mark.asyncio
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


class TestCompleteTaskArguments:
    @pytest.mark.asyncio
    async def test_complete_the_task_with_the_result(self) -> None:
        async with connect(
            create_server(result_timeout_seconds=EVENT_TIMEOUT)
        ) as client:
            received = await listen(client, TASK_CREATED)
            [task] = await started_tasks(client, 1)
            [occurrence] = await asyncio.wait_for(received, EVENT_TIMEOUT)
            accepted = await client.call_tool(
                COMPLETE_TASK, complete_task_arguments(task.task_id, RESULT)
            )
            final = await ended(task)

        assert occurrence.event_id == task.task_id
        assert accepted.is_error is False
        assert outcome_of(final).structured_content == RESULT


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


class TestSkillInstructions:
    def test_strips_the_frontmatter(self) -> None:
        frontmatter = f"---\nname: {SKILL_NAME}\ndescription: Summarize.\n---\n"
        skill = Skill.from_files({"SKILL.md": f"{frontmatter}\nDo it.\n"})

        assert skill_instructions(skill) == "Do it."
