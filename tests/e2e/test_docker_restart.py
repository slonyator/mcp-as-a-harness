"""Opt-in end to end: the client agent survives an MCP server restart.

Run with `make e2e`; it needs Docker and a `.env` with a real provider key.

The reconnect timeout is longer than the client agent's own reconnect, about 20
attempts 1 s apart. The worker logs its subscription once at the first start and
again after the restart.
"""

import asyncio
from typing import Final

import httpx2

from tests.e2e.client_api import read_task, submit
from tests.e2e.stack import (
    LLM_TIMEOUT,
    STACK_MARKS,
    STARTUP_TIMEOUT,
    TEXT,
    Stack,
    compose,
    logs,
    started_at,
    wait_for_log,
)

pytestmark = list(STACK_MARKS)

RESTART_TIMEOUT: Final = 120.0
RECONNECT_TIMEOUT: Final = 90.0
SUBSCRIBED_TWICE: Final = r"(?s)(subscribed to task\.created.*){2}"


def _restart(stack: Stack) -> None:
    _ = compose(stack, "restart", "mcp-server", "server-agent")


def _wait_for_resubscription(stack: Stack) -> None:
    """Wait until the restarted worker listens again; it misses earlier tasks."""
    _ = wait_for_log(stack, "server-agent", SUBSCRIBED_TWICE, STARTUP_TIMEOUT)


async def _restart_under_an_open_stream(stack: Stack) -> None:
    """Restart the MCP server and the worker; the open stream must then end.

    The stream ends only when the response does; a cut connection raises
    instead.
    """
    async with (
        asyncio.timeout(RESTART_TIMEOUT),
        httpx2.AsyncClient(base_url=stack.client_url, timeout=RESTART_TIMEOUT) as http,
        http.stream("GET", "/events") as events,
    ):
        _ = events.raise_for_status()
        await asyncio.to_thread(_restart, stack)
        async for _line in events.aiter_lines():
            pass


async def _events_status(stack: Stack) -> int:
    async with (
        httpx2.AsyncClient(
            base_url=stack.client_url, timeout=RECONNECT_TIMEOUT
        ) as http,
        http.stream("GET", "/events") as events,
    ):
        return events.status_code


async def test_client_agent_recovers_after_mcp_server_restart(stack: Stack) -> None:
    started = await asyncio.to_thread(started_at, stack, "client-agent")

    await _restart_under_an_open_stream(stack)
    assert await _events_status(stack) == 200
    await asyncio.to_thread(_wait_for_resubscription, stack)
    streamed = await submit(stack.client_url, TEXT, LLM_TIMEOUT)

    assert streamed.task.status == "completed"
    assert streamed.task.result is not None
    assert streamed.task.result.summary
    assert len(streamed.task.result.keywords) == 3
    assert await read_task(stack.client_url, streamed.task_id) == streamed.task
    assert await asyncio.to_thread(started_at, stack, "client-agent") == started
    client_logs = await asyncio.to_thread(logs, stack, "client-agent")
    assert "MCP events connection reopened" in client_logs
    assert "completion listener failed" not in client_logs
    assert client_logs.count(f"task result {streamed.task_id}") == 1
