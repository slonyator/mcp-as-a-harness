"""A posted text completes with a real model on the real stack."""

import asyncio
import logging
import re

import pytest

from tests.e2e.client_api import following, read_task
from tests.e2e.stack import LLM_TIMEOUT, STACK_MARKS, TEXT, Stack, logs
from tests.support.server_agent import CONVERSATION_SKILL, TASK_SKILL, skill_uri

pytestmark = list(STACK_MARKS)
LOGGER = logging.getLogger(__name__)
TOPIC = re.compile(
    r"bee|honey|pollinat|colon|crop|flower|food|agricultur", re.IGNORECASE
)
CONVERSATION = """\
Maya: The spring release is due on Friday, but the payment tests still fail.
Tom: I found the cause. The bank changed its test certificate.
Maya: Can you fix that before Friday?
Tom: Not safely. I need until Tuesday.
Priya: Then let us move the release to Wednesday. I will tell the customers today.
Maya: Agreed. Tom fixes the payment tests first, and we release on Wednesday."""
CONVERSATION_TOPIC = re.compile(
    r"release|payment|certificate|wednesday|postpone|delay", re.IGNORECASE
)


@pytest.mark.parametrize(
    ("text", "skill", "topic"),
    [
        (TEXT, TASK_SKILL, TOPIC),
        (CONVERSATION, CONVERSATION_SKILL, CONVERSATION_TOPIC),
    ],
    ids=["prose", "conversation"],
)
async def test_completed_task_has_summary_and_three_keywords(
    stack: Stack, text: str, skill: str, topic: re.Pattern[str]
) -> None:
    async with following(stack.client_url, LLM_TIMEOUT) as client:
        streamed = await client.post(text)
    task_id = streamed.task_id
    LOGGER.info("happy path task %s event=%s", task_id, streamed.event)
    task = await read_task(stack.client_url, task_id)
    ordered = await asyncio.to_thread(logs, stack)
    loaded = [
        line
        for line in ordered.splitlines()
        if f"for {task_id}" in line and "skill loaded" in line
    ]
    LOGGER.info("task %s loaded %s", task_id, loaded)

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
    assert topic.search(task.result.summary) or any(topic.search(k) for k in keywords)

    expected = (
        f"task created {task_id}",
        f"task claimed {task_id}",
        f"event received task.created {task_id}",
        f"skill selection {task_id}",
        f"skill loaded {skill_uri(skill)} for {task_id}",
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
    verdicts = (f"review accepted {task_id}", f"revision requested {task_id}")
    verdict_lines = [
        line for line in ordered.splitlines() for verdict in verdicts if verdict in line
    ]
    assert len(verdict_lines) == 1
