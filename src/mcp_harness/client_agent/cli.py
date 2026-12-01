"""Interactive loop: one create_task per non-blank input line."""

import asyncio
import sys
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Final, TextIO

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventSubscription
from pydantic_ai import Agent
from pydantic_ai.mcp import MCPToolsetClient

from mcp_harness.client_agent.agent import create_agent, handle_input
from mcp_harness.client_agent.connection import connect_with_retry
from mcp_harness.client_agent.listener import display_completions
from mcp_harness.contract import TASK_COMPLETED, subscribe


@dataclass(frozen=True, slots=True)
class Terminal:
    """Where the CLI reads input lines and writes replies and results."""

    readline: Callable[[], str] = sys.stdin.readline
    output: TextIO = sys.stdout


STANDARD_TERMINAL: Final = Terminal()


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
                _ = output.write(f"{(await handle_input(agent, text)).reply}\n")
                output.flush()
        _ = listener.cancel()


async def serve[TransportT: ClientTransport](
    connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
    server: MCPToolsetClient,
    model: str,
    *,
    attempts: int,
    terminal: Terminal = STANDARD_TERMINAL,
) -> None:
    """Connect the listener with retries, then run the CLI.

    The listener connects first, which proves the server is up. The agent is then
    entered, so its toolset holds one MCP session for the whole run.
    """
    agent = create_agent(server, model)
    async with connect_with_retry(connect, attempts=attempts) as client, agent:
        subscription = subscribe(client, TASK_COMPLETED)
        lines = read_lines(terminal.readline)
        await run_cli(agent, client, subscription, lines, terminal.output)
