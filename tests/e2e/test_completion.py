"""A text completes with a real model on the real stack, posted or called plainly."""

import asyncio
import logging
import re

import httpx2
import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport

from mcp_harness.contract import ANALYZE_TEXT, TRANSLATE_TEXT, Payload, TaskResult
from tests.e2e.client_api import following, read_task
from tests.e2e.stack import (
    LLM_TIMEOUT,
    STACK_MARKS,
    TEXT,
    Stack,
    logs,
    timestamp,
)
from tests.support.server_agent import CONVERSATION_SKILL, TASK_SKILL, skill_uri
from tests.support.tasks import result_of

pytestmark = list(STACK_MARKS)
LOGGER = logging.getLogger(__name__)
CREATED = "task created "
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


def assert_summarized(result: TaskResult, topic: re.Pattern[str]) -> None:
    """One summary line and three distinct keywords, on the text's topic."""
    keywords = [word.strip().casefold() for word in result.keywords]
    assert len(keywords) == 3
    assert all(keywords)
    assert len(set(keywords)) == 3
    assert "\n" not in result.summary
    assert 10 <= len(result.summary) <= 400
    assert topic.search(result.summary) or any(topic.search(k) for k in keywords)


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
    assert isinstance(task.result, TaskResult)
    assert_summarized(task.result, topic)

    expected = (
        f"task created {task_id}",
        f"task claimed {task_id}",
        f"event received work.available {task_id}",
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


@pytest.mark.parametrize("path", ["/mcp", "/health"])
async def test_the_published_server_answers_a_foreign_host_and_origin_with_a_refusal(
    stack: Stack, path: str
) -> None:
    url = stack.mcp_url.removesuffix("/mcp") + path
    async with httpx2.AsyncClient(timeout=LLM_TIMEOUT) as http:
        own = await http.get(url)
        foreign_host = await http.get(url, headers={"host": "evil.example:8000"})
        foreign_origin = await http.get(url, headers={"origin": "http://evil.example"})

    assert own.status_code != httpx2.codes.MISDIRECTED_REQUEST
    assert foreign_host.status_code == httpx2.codes.MISDIRECTED_REQUEST
    assert foreign_origin.status_code == httpx2.codes.FORBIDDEN


async def test_a_plain_mcp_call_returns_summary_and_three_keywords(
    stack: Stack,
) -> None:
    since = timestamp()
    plain = Client(
        StreamableHttpTransport(stack.mcp_url), mode="legacy", timeout=LLM_TIMEOUT
    )
    async with plain:
        listed = await plain.list_tools()
        called = await plain.call_tool(ANALYZE_TEXT, Payload.process(TEXT))
    ordered = await asyncio.to_thread(logs, stack, since=since)
    [task_id] = [
        line.split(CREATED, 1)[1].split()[0]
        for line in ordered.splitlines()
        if CREATED in line
    ]
    LOGGER.info("plain call %s", task_id)

    assert [tool.name for tool in listed] == [ANALYZE_TEXT, TRANSLATE_TEXT]
    assert called.is_error is False
    assert_summarized(result_of(called), TOPIC)
    expected = (
        f"task created {task_id}",
        f"task claimed {task_id}",
        f"event received work.available {task_id}",
        f"agent run {task_id}",
        f"task completed {task_id}",
    )
    observed = [
        message
        for line in ordered.splitlines()
        for message in expected
        if message in line
    ]
    assert observed == list(expected)
    assert f"task ended {task_id}" not in ordered
