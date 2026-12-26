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
    """Validate the environment, configure telemetry and run the listener.

    A worker id names the Logfire service, the agent and the claimant, so
    each of several event agents is told apart in a trace.
    """
    try:
        settings = Settings.load(os.environ)
    except InvalidError as error:
        raise SystemExit(str(error)) from error
    service = telemetry.Service(settings.worker_id or "server-agent")
    service.configure()
    logfire.instrument_pydantic_ai()
    try:
        worker = Worker(
            settings.model, server=settings.mcp_url, name=settings.worker_id
        )
    except UserError as error:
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
