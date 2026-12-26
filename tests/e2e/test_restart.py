"""An open client stream survives an MCP server and event-agent restart."""

import asyncio
import logging

from tests.e2e.client_api import following, read_task
from tests.e2e.stack import (
    LLM_TIMEOUT,
    SERVICES,
    STACK_MARKS,
    STARTUP_TIMEOUT,
    SUBSCRIBED,
    TEXT,
    Lifetime,
    Stack,
    end_lifetimes,
    logs,
    service_lifetime,
    wait_for_log,
)

pytestmark = list(STACK_MARKS)
LOGGER = logging.getLogger(__name__)


def restart_services(
    stack: Stack, original: dict[str, Lifetime]
) -> dict[str, Lifetime]:
    """Restart the MCP services and establish readiness in the new lifetime."""
    _ = end_lifetimes(
        stack, "restart", original["mcp-server"], original["worker-agent-1"]
    )
    current = {service: service_lifetime(stack, service) for service in SERVICES}
    _ = wait_for_log(
        stack,
        "worker-agent-1",
        SUBSCRIBED,
        STARTUP_TIMEOUT,
        since=current["worker-agent-1"].start,
    )
    for lifetime in current.values():
        LOGGER.info("project=%s after restart %s", stack.project, lifetime)
    return current


async def test_client_agent_recovers_after_mcp_server_restart(stack: Stack) -> None:
    original = {
        service: await asyncio.to_thread(service_lifetime, stack, service)
        for service in SERVICES
    }
    async with following(stack.client_url, STARTUP_TIMEOUT + LLM_TIMEOUT) as client:
        current: dict[str, Lifetime] = await asyncio.to_thread(
            restart_services, stack, original
        )
        streamed = await client.post(TEXT)
    task_id = streamed.task_id
    LOGGER.info("restart task %s event=%s", task_id, streamed.event)
    fetched = await read_task(stack.client_url, task_id)
    client_logs = await asyncio.to_thread(logs, stack, "client-agent")

    assert current["mcp-server"].start > original["mcp-server"].start
    assert current["worker-agent-1"].start > original["worker-agent-1"].start
    assert current["client-agent"] == original["client-agent"]
    assert streamed.event == "task.completed"
    assert streamed.task.status == "completed"
    assert streamed.task.result is not None
    assert fetched == streamed.task
    assert client_logs.count(f"task result {task_id}") == 1
