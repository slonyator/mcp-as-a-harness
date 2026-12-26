"""A task cancelled while the event agent is stopped stays cancelled."""

import asyncio
import logging

from tests.e2e.client_api import following, read_task
from tests.e2e.stack import (
    LLM_TIMEOUT,
    STACK_MARKS,
    STARTUP_TIMEOUT,
    SUBSCRIBED,
    TEXT,
    Lifetime,
    Stack,
    compose,
    end_lifetimes,
    logs,
    service_lifetime,
    wait_for_log,
)

pytestmark = list(STACK_MARKS)
LOGGER = logging.getLogger(__name__)


def start_worker(stack: Stack) -> Lifetime:
    """Start the event agent and wait for this lifetime's subscription."""
    _ = compose(stack, "start", "worker-agent-1")
    lifetime = service_lifetime(stack, "worker-agent-1")
    LOGGER.info("project=%s after start %s", stack.project, lifetime)
    _ = wait_for_log(
        stack, "worker-agent-1", SUBSCRIBED, STARTUP_TIMEOUT, since=lifetime.start
    )
    return lifetime


async def test_task_cancelled_while_event_agent_is_stopped(stack: Stack) -> None:
    original = await asyncio.to_thread(service_lifetime, stack, "worker-agent-1")
    try:
        _initial_stop: dict[str, str] = await asyncio.to_thread(
            end_lifetimes, stack, "stop", original
        )
        async with following(stack.client_url, LLM_TIMEOUT) as client:
            streamed = await client.post_and_cancel(TEXT)
        LOGGER.info("cancel task %s event=%s", streamed.task_id, streamed.event)
    finally:
        lifetime = await asyncio.to_thread(start_worker, stack)
    try:
        fetched = await read_task(stack.client_url, streamed.task_id)
        client_logs = await asyncio.to_thread(logs, stack, "client-agent")
        server_logs = await asyncio.to_thread(logs, stack, "mcp-server")
    finally:
        stopped: dict[str, str] = await asyncio.to_thread(
            end_lifetimes, stack, "stop", lifetime
        )

    assert streamed.event == "task.cancelled"
    assert streamed.task.status == "cancelled"
    assert fetched == streamed.task
    assert client_logs.count(f"task cancelled {streamed.task_id}") == 1
    assert f"task claimed {streamed.task_id}" not in server_logs
    assert (
        f"event received work.available {streamed.task_id}"
        not in stopped["worker-agent-1"]
    )
