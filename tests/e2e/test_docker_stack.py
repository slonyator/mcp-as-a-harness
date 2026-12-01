"""Opt-in end to end: the real Compose stack with the real model.

Run with `make e2e`; it needs Docker and a `.env` with a real provider key.
"""

import asyncio
import logging
import re
import time

import pytest

from mcp_harness.client_agent.connection import open_client
from mcp_harness.contract import (
    GET_TASK,
    Task,
    get_task_arguments,
    task_from_result,
)
from tests.e2e.client_api import Streamed, read_task, submit
from tests.e2e.stack import (
    LLM_TIMEOUT,
    STACK_MARKS,
    STARTUP_TIMEOUT,
    TEXT,
    Stack,
    timer_task_id,
)

pytestmark = list(STACK_MARKS)

LOGGER = logging.getLogger(__name__)

TOPIC = re.compile(
    r"bee|honey|pollinat|colon|crop|flower|food|agricultur", re.IGNORECASE
)


@pytest.fixture(scope="module")
def streamed(stack: Stack) -> Streamed:
    """POST TEXT to the real client API and capture what /events delivers."""
    result = asyncio.run(submit(stack.client_url, TEXT, LLM_TIMEOUT))
    LOGGER.info("client task %s result=%r", result.task_id, result.task.result)
    return result


async def _get_task(stack: Stack, task_id: str) -> Task:
    async with open_client(stack.url) as client:
        return task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(task_id))
        )


async def test_posted_text_becomes_task_description(
    stack: Stack, streamed: Streamed
) -> None:
    task = await _get_task(stack, streamed.task_id)

    assert task.description == TEXT


async def test_completed_task_has_summary_and_three_keywords(
    stack: Stack, streamed: Streamed
) -> None:
    task = await _get_task(stack, streamed.task_id)

    assert await read_task(stack.client_url, streamed.task_id) == task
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


async def test_timer_task_completes_without_input(stack: Stack) -> None:
    task_id = await asyncio.to_thread(timer_task_id, stack, STARTUP_TIMEOUT)
    deadline = time.monotonic() + LLM_TIMEOUT
    task = await _get_task(stack, task_id)
    while task.status != "completed" and time.monotonic() < deadline:
        await asyncio.sleep(1)
        task = await _get_task(stack, task_id)

    assert task.status == "completed"
    assert task.result is not None
    assert len(task.result.keywords) == 3
    LOGGER.info(
        "timer task %s summary=%r keywords=%r",
        task_id,
        task.result.summary,
        task.result.keywords,
    )
