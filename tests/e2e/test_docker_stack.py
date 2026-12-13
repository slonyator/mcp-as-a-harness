"""Post a task and verify the MCP event and HTTP result on the real stack."""

import asyncio
import logging
import re
from typing import Final

from fastmcp_events import EventOccurrence, EventsClientExtension

from mcp_harness.contract import SKILL_URI, TASK_CREATED, subscribe, task_created_from
from mcp_harness.contract.connection import Session
from tests.conftest import collect, wait_until_active
from tests.e2e.client_api import Streamed, read_task, submit
from tests.e2e.stack import LLM_TIMEOUT, STACK_MARKS, TEXT, Stack, logs

pytestmark = list(STACK_MARKS)
LOGGER = logging.getLogger(__name__)
EVENTS: Final = EventsClientExtension()
TOPIC = re.compile(
    r"bee|honey|pollinat|colon|crop|flower|food|agricultur", re.IGNORECASE
)


async def submit_with_event(stack: Stack) -> tuple[Streamed, EventOccurrence]:
    """Establish the MCP subscription before making the single HTTP submission."""
    async with (
        asyncio.timeout(LLM_TIMEOUT),
        Session.http(stack.url, EVENTS) as client,
    ):
        subscription = subscribe(client, TASK_CREATED)
        async with asyncio.TaskGroup() as tasks:
            observation = tasks.create_task(collect(subscription, 1))
            await wait_until_active(subscription)
            streamed = await submit(stack.client_url, TEXT, LLM_TIMEOUT)
        [occurrence] = observation.result()
    return streamed, occurrence


async def test_completed_task_has_summary_and_three_keywords(stack: Stack) -> None:
    streamed, occurrence = await submit_with_event(stack)
    task_id = streamed.task_id
    LOGGER.info("happy path task %s event=%s", task_id, streamed.event)
    task = await read_task(stack.client_url, task_id)
    ordered = await asyncio.to_thread(logs, stack)
    created = task_created_from(occurrence)

    assert occurrence.event_id == created.task_id == task_id
    assert created.description == TEXT
    assert streamed.event == "task.completed"
    assert streamed.task == task
    assert task.status == "completed"
    assert task.result is not None
    keywords = [word.strip().casefold() for word in task.result.keywords]
    assert len(keywords) == 3
    assert all(keywords)
    assert len(set(keywords)) == 3
    assert "\n" not in task.result.summary
    assert 10 <= len(task.result.summary) <= 400
    assert TOPIC.search(task.result.summary) or any(TOPIC.search(k) for k in keywords)

    expected = (
        f"task created {task_id}",
        f"event received task.created {task_id}",
        f"skill loaded {SKILL_URI} for {task_id}",
        f"agent run {task_id}",
        f"task completed {task_id}",
        f"task result {task_id}",
    )
    observed = [
        message
        for line in ordered.splitlines()
        for message in expected
        if message in line
    ]
    assert observed == list(expected)
