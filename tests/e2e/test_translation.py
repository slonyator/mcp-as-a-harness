"""A text that asks for a translation is translated and proofread by two agents."""

import asyncio
import logging
import re

import pytest

from mcp_harness.contract import PROOFREADING, Translation
from tests.e2e.client_api import following, read_task
from tests.e2e.stack import (
    LLM_TIMEOUT,
    SECOND_EVENT_AGENT,
    STACK_MARKS,
    TEXT,
    Stack,
    logs,
)

pytestmark = list(STACK_MARKS)
LOGGER = logging.getLogger(__name__)
EVENT_AGENTS = ("server-agent", SECOND_EVENT_AGENT)
REQUEST = f"Please translate this sentence into German: {TEXT}"


@pytest.fixture(scope="module")
def profiles() -> tuple[str, ...]:
    """Start the second event agent, as a translation needs two."""
    return (SECOND_EVENT_AGENT,)


def mentions(line: str, message: str) -> bool:
    """Whether the line logs `message` whole, so a task id never matches its step."""
    return re.search(rf"{re.escape(message)}(?![\w:-])", line) is not None


def sequence(ordered: str, expected: tuple[str, ...]) -> list[str]:
    """The expected messages in the order the log lines show them."""
    return [
        message
        for line in ordered.splitlines()
        for message in expected
        if mentions(line, message)
    ]


async def test_a_translation_is_proofread_by_another_event_agent(
    stack: Stack,
) -> None:
    async with following(stack.client_url, LLM_TIMEOUT) as client:
        streamed = await client.post(REQUEST)
    task_id = streamed.task_id
    step_id = f"{task_id}:{PROOFREADING}"
    LOGGER.info("translation task %s event=%s", task_id, streamed.event)
    task = await read_task(stack.client_url, task_id)
    server_logs = await asyncio.to_thread(logs, stack, "mcp-server")
    client_logs = await asyncio.to_thread(logs, stack, "client-agent")
    agent_logs = {
        agent: await asyncio.to_thread(logs, stack, agent) for agent in EVENT_AGENTS
    }
    worked = {
        agent: sequence(
            output,
            (
                f"event received work.available {task_id}",
                f"event received work.available {step_id}",
            ),
        )
        for agent, output in agent_logs.items()
    }
    LOGGER.info("translation task %s worked %s", task_id, worked)

    assert streamed.event == "task.completed"
    assert streamed.task == task
    assert task.status == "completed"
    assert isinstance(task.result, Translation)
    assert task.result.translation.strip()
    assert task.result.translation.strip().casefold() != TEXT.casefold()
    assert client_logs.count(f"task result {task_id}") == 1
    expected = (
        f"task created {task_id}",
        f"task claimed {task_id}",
        f"task completed {task_id}",
        f"task created {step_id}",
        f"task claimed {step_id}",
        f"task completed {step_id}",
    )
    assert sequence(server_logs, expected) == list(expected)
    assert sorted(worked.values()) == [
        [f"event received work.available {task_id}"],
        [f"event received work.available {step_id}"],
    ]
