"""Interactive loop: one create_task per non-blank input line."""

import asyncio
import sys
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from typing import TextIO

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventSubscription
from pydantic_ai import Agent

from mcp_harness.client_agent.agent import create_agent, handle_input
from mcp_harness.client_agent.connection import connect_with_retry
from mcp_harness.client_agent.listener import display_completions
from mcp_harness.contract import TASK_COMPLETED, subscribe


async def read_lines(readline: Callable[[], str]) -> AsyncIterator[str]:
    """Yield lines from a blocking `readline` in a worker thread until EOF."""
    while line := await asyncio.to_thread(readline):
        yield line


async def run_cli[TransportT: ClientTransport](
    agent: Agent[None, str],
    client: Client[TransportT],
    subscription: EventSubscription,
    lines: AsyncIterator[str],
    output: TextIO,
) -> None:
    """Handle input lines while displaying completions, until the lines end."""
    async with asyncio.TaskGroup() as group:
        listener = group.create_task(display_completions(client, subscription, output))
        async for line in lines:
            text = line.strip()
            if text:
                _ = output.write(f"{await handle_input(agent, text)}\n")
                output.flush()
        _ = listener.cancel()


async def serve[TransportT: ClientTransport](
    connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
    model: str,
    *,
    attempts: int,
    readline: Callable[[], str] = sys.stdin.readline,
    output: TextIO = sys.stdout,
) -> None:
    """Connect with retries, then run the CLI on that one client session."""
    async with connect_with_retry(connect, attempts=attempts) as client:
        agent = create_agent(client, model)
        subscription = subscribe(client, TASK_COMPLETED)
        await run_cli(agent, client, subscription, read_lines(readline), output)
