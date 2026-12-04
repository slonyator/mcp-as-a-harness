"""Run the event agent: `python -m mcp_harness.server_agent`."""

import asyncio
import os
from functools import partial

import logfire
from pydantic_ai.exceptions import UserError

from mcp_harness import telemetry
from mcp_harness.server_agent.consumer import build_agent, consume
from mcp_harness.server_agent.settings import SettingsError, load_settings
from mcp_harness.server_agent.startup import Connection, UnreachableError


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
        connection = Connection(
            partial(Connection.http, settings.mcp_url),
            attempts=settings.connect_attempts,
        )
        asyncio.run(connection.run(partial(consume, agent=agent)))
    except UnreachableError as error:
        raise SystemExit(str(error)) from error


if __name__ == "__main__":
    main()
