"""Run the event agent: `python -m mcp_harness.server_agent`."""

import asyncio
import os
from functools import partial

import logfire
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from pydantic_ai.exceptions import UserError

from mcp_harness import telemetry
from mcp_harness.server_agent.events import Listener
from mcp_harness.server_agent.settings import InvalidError, Settings
from mcp_harness.server_agent.startup import Connection, UnreachableError
from mcp_harness.server_agent.tasks import Agent


def main() -> None:
    """Configure telemetry, validate the environment and run the listener."""
    telemetry.configure("server-agent")
    logfire.instrument_pydantic_ai()
    try:
        settings = Settings.load(os.environ)
        agent = Agent(settings.model)
    except (InvalidError, UserError) as error:
        raise SystemExit(str(error)) from error

    async def listen(client: Client[StreamableHttpTransport]) -> None:
        await Listener(client, agent).run()

    try:
        connection = Connection(
            partial(Connection.http, settings.mcp_url),
            attempts=settings.connect_attempts,
        )
        asyncio.run(connection.run(listen))
    except UnreachableError as error:
        raise SystemExit(str(error)) from error


if __name__ == "__main__":
    main()
