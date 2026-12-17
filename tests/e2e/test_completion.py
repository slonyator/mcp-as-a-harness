"""A posted text completes with a real model on the real stack."""

import asyncio
import logging
import re

from tests.e2e.client_api import following, read_task
from tests.e2e.stack import LLM_TIMEOUT, STACK_MARKS, TEXT, Stack, logs
from tests.support.server_agent import TASK_SKILL, skill_uri

pytestmark = list(STACK_MARKS)
LOGGER = logging.getLogger(__name__)
TOPIC = re.compile(
    r"bee|honey|pollinat|colon|crop|flower|food|agricultur", re.IGNORECASE
)


async def test_completed_task_has_summary_and_three_keywords(stack: Stack) -> None:
    async with following(stack.client_url, LLM_TIMEOUT) as client:
        streamed = await client.post(TEXT)
    task_id = streamed.task_id
    LOGGER.info("happy path task %s event=%s", task_id, streamed.event)
    task = await read_task(stack.client_url, task_id)
    ordered = await asyncio.to_thread(logs, stack)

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
        f"skill selection {task_id}",
        f"skill loaded {skill_uri(TASK_SKILL)} for {task_id}",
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
