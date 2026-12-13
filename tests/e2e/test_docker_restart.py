"""An open client stream survives an MCP server and event-agent restart."""

import asyncio
import logging
import secrets

import httpx2
import pytest
from fastmcp_tasks.client_models import (
    CancelTaskRequest,
    CancelTaskRequestParams,
    GetTaskRequest,
    GetTaskRequestParams,
)
from mcp.types import INVALID_PARAMS, Result

from mcp_harness.contract.connection import MCP_ERROR, Session
from tests.e2e.client_api import find_task, post_task, read_task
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
    timestamp,
    wait_for_log,
)

pytestmark = list(STACK_MARKS)
LOGGER = logging.getLogger(__name__)


def restart_services(
    stack: Stack, original: dict[str, Lifetime]
) -> dict[str, Lifetime]:
    """Restart the MCP services and establish readiness in the new lifetime."""
    _ = end_lifetimes(
        stack, "restart", original["mcp-server"], original["server-agent"]
    )
    current = {service: service_lifetime(stack, service) for service in SERVICES}
    _ = wait_for_log(
        stack,
        "server-agent",
        SUBSCRIBED,
        STARTUP_TIMEOUT,
        since=current["server-agent"].start,
    )
    for lifetime in current.values():
        LOGGER.info("project=%s after restart %s", stack.project, lifetime)
    return current


async def check_unknown_task(stack: Stack) -> None:
    """Exercise the MCP server's own expected status and cancel responses."""
    task_id = secrets.token_urlsafe(32)
    async with asyncio.timeout(10), Session.http(stack.url) as client:
        requests = (
            GetTaskRequest(params=GetTaskRequestParams(task_id=task_id)),
            CancelTaskRequest(params=CancelTaskRequestParams(task_id=task_id)),
        )
        for request in requests:
            before = timestamp()
            with pytest.raises(MCP_ERROR) as rejected:
                _response: Result = await client.session.send_request(request, Result)
            LOGGER.info(
                "unknown task %s %s project=%s request=%s to %s",
                request.method,
                task_id,
                stack.project,
                before,
                timestamp(),
            )
            assert rejected.value.error.code == INVALID_PARAMS
            assert rejected.value.error.message == f"Task {task_id} not found"


async def test_client_agent_recovers_after_mcp_server_restart(stack: Stack) -> None:
    original = {
        service: await asyncio.to_thread(service_lifetime, stack, service)
        for service in SERVICES
    }
    async with (
        asyncio.timeout(STARTUP_TIMEOUT + LLM_TIMEOUT),
        httpx2.AsyncClient(base_url=stack.client_url, timeout=LLM_TIMEOUT) as http,
        http.stream("GET", "/events") as events,
    ):
        _ = events.raise_for_status()
        current: dict[str, Lifetime] = await asyncio.to_thread(
            restart_services, stack, original
        )
        await check_unknown_task(stack)
        task_id = await post_task(http, TEXT)
        streamed = await find_task(events.aiter_lines(), task_id)
    LOGGER.info("restart task %s event=%s", task_id, streamed.event)
    fetched = await read_task(stack.client_url, task_id)
    client_logs = await asyncio.to_thread(logs, stack, "client-agent")

    assert current["mcp-server"].start > original["mcp-server"].start
    assert current["server-agent"].start > original["server-agent"].start
    assert current["client-agent"] == original["client-agent"]
    assert streamed.event == "task.completed"
    assert streamed.task.status == "completed"
    assert streamed.task.result is not None
    assert fetched == streamed.task
    assert client_logs.count(f"task result {task_id}") == 1
