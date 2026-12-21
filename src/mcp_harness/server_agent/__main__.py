"""Run the event agent: `python -m mcp_harness.server_agent`."""

import asyncio
import os
from functools import partial

import logfire
from pydantic_ai.exceptions import UserError

from mcp_harness import telemetry
from mcp_harness.contract import Session, UnavailableError
from mcp_harness.server_agent.running import Running
from mcp_harness.server_agent.settings import InvalidError, Settings
from mcp_harness.server_agent.tasks import Worker


def main() -> None:
    """Configure telemetry, validate the environment and run the listener."""
    service = telemetry.Service("server-agent")
    service.configure()
    logfire.instrument_pydantic_ai()
    try:
        settings = Settings.load(os.environ)
        worker = Worker(settings.model, server=settings.mcp_url)
    except (InvalidError, UserError) as error:
        raise SystemExit(str(error)) from error

    logfire.info(
        "event agent starting",
        model=settings.model,
        attempts=settings.connect_attempts,
    )
    running = Running(
        partial(Session.http, settings.mcp_url),
        worker,
        attempts=settings.connect_attempts,
    )
    try:
        asyncio.run(running.run())
    except UnavailableError as error:
        raise SystemExit(str(error)) from error
    finally:
        service.flush()


if __name__ == "__main__":
    main()
