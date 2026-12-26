"""Run the event agent: `python -m mcp_harness.server_agent`."""

import asyncio
import os
from functools import partial

import logfire
from pydantic_ai.exceptions import UserError

from mcp_harness import telemetry
from mcp_harness.contract import Session, UnavailableError
from mcp_harness.server_agent.running import Loop
from mcp_harness.server_agent.settings import InvalidError, Settings
from mcp_harness.server_agent.tasks import Worker


def main() -> None:
    """Configure telemetry, validate the environment and run the listener.

    A worker id names the Logfire service and the agent and starts the claimant, so
    each of several event agents is told apart in a trace.
    """
    worker_id = Settings.identify(os.environ)
    service = telemetry.Service(worker_id or "server-agent")
    service.configure()
    logfire.instrument_pydantic_ai()
    try:
        settings = Settings.load(os.environ)
        worker = Worker(
            settings.model, server=settings.mcp_url, name=settings.worker_id
        )
    except (InvalidError, UserError) as error:
        raise SystemExit(str(error)) from error

    logfire.info(
        "event agent starting",
        model=settings.model,
        attempts=settings.connect_attempts,
    )
    loop = Loop(
        partial(Session.http, settings.mcp_url),
        worker,
        attempts=settings.connect_attempts,
    )
    try:
        asyncio.run(loop.run())
    except UnavailableError as error:
        raise SystemExit(str(error)) from error
    finally:
        service.flush()


if __name__ == "__main__":
    main()
