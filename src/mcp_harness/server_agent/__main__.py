"""Run the event agent: `python -m mcp_harness.server_agent`."""

import asyncio
import os
from functools import partial

import logfire
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension
from pydantic_ai.exceptions import UserError

from mcp_harness import telemetry
from mcp_harness.server_agent.connection import ConnectionFailedError, run_connected
from mcp_harness.server_agent.consumer import consume
from mcp_harness.server_agent.processing import TaskAgent, build_agent
from mcp_harness.server_agent.settings import SettingsError, load_settings


def http_client(url: str) -> Client[StreamableHttpTransport]:
    """Build an HTTP MCP client with the Events and Skills extensions."""
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    return Client(StreamableHttpTransport(url), extensions=extensions)


async def _consume(client: Client[StreamableHttpTransport], agent: TaskAgent) -> None:
    await consume(client, agent)


async def serve(url: str, agent: TaskAgent, attempts: int) -> None:
    """Connect to the MCP server and consume task.created forever."""
    await run_connected(
        partial(http_client, url), partial(_consume, agent=agent), attempts=attempts
    )


def main() -> None:
    """Configure telemetry, validate the environment and run the consumer."""
    telemetry.configure("server-agent")
    logfire.instrument_pydantic_ai()
    try:
        settings = load_settings(os.environ)
        agent = build_agent(settings.model)
    except (SettingsError, UserError) as error:
        raise SystemExit(str(error)) from error
    try:
        asyncio.run(serve(settings.mcp_url, agent, settings.connect_attempts))
    except ConnectionFailedError as error:
        raise SystemExit(str(error)) from error


if __name__ == "__main__":
    main()
