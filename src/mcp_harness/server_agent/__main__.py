"""Run the event agent: `python -m mcp_harness.server_agent`."""

import asyncio
import os
import signal
from functools import partial
from typing import Final, cast

import logfire
from fastmcp.client.transports import ClientTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension
from pydantic_ai.exceptions import UserError

from mcp_harness import telemetry
from mcp_harness.contract import (
    COMPLETE_TASK,
    FAIL_TASK,
    PROTOCOL_ERROR,
    Session,
    UnavailableError,
)
from mcp_harness.server_agent.events import Listener
from mcp_harness.server_agent.settings import InvalidError, Settings
from mcp_harness.server_agent.tasks import TASK_ERRORS, Agent

EXPECTED_OUTCOMES: Final = (
    telemetry.Outcome("events/stream", "-32000"),
    *(
        outcome
        for tool in (COMPLETE_TASK, FAIL_TASK)
        for outcome in (
            telemetry.Outcome(
                name=f"tools/call {tool}", message="task .+ is not waiting"
            ),
            telemetry.Outcome(
                name=f"tools/call {tool}", code="-32000", raised=(PROTOCOL_ERROR,)
            ),
            telemetry.Outcome(
                name=f"tools/call {tool}", code="-32001", raised=(PROTOCOL_ERROR,)
            ),
            telemetry.Outcome(
                name=f"MCP send tools/call {tool}", raised=(TimeoutError,)
            ),
        )
    ),
    telemetry.Outcome(
        within="event agent task {task_id}", raised=(asyncio.CancelledError,)
    ),
    telemetry.Outcome(within="agent run {task_id}", raised=TASK_ERRORS),
)
"""What the event agent handles itself, so it exports as a warning.

A server restart closes the task.created stream, and the listener resumes. A
hand-back the server rejects as no longer waiting, or that is cut, refused or
runs out of time, is logged and skipped. A run that fails with a caught type is
handed back as a failure and logged once, so the run's spans are no error.
"""


def main() -> None:
    """Configure telemetry, validate the environment and run the listener."""
    telemetry.configure("server-agent")
    logfire.instrument_pydantic_ai()
    try:
        settings = Settings.load(os.environ)
        agent = Agent(settings.model)
    except (InvalidError, UserError) as error:
        raise SystemExit(str(error)) from error

    extensions = [EventsClientExtension(), SkillsClientExtension()]
    session = Session(
        partial(Session.http, settings.mcp_url, *extensions),
        attempts=settings.connect_attempts,
    )

    async def listen() -> None:
        await _listen(session, agent)

    try:
        with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
            asyncio.run(listen())
    except UnavailableError as error:
        raise SystemExit(str(error)) from error
    finally:
        telemetry.flush()


async def _listen[TransportT: ClientTransport](
    session: Session[TransportT], agent: Agent
) -> None:
    loop = asyncio.get_running_loop()
    stopping = [False]
    task = cast("asyncio.Task[None]", asyncio.current_task())
    loop.add_signal_handler(signal.SIGTERM, _cancel_listener, task, stopping)
    try:
        await _listen_session(session, agent)
    except asyncio.CancelledError:
        if not stopping[0]:
            raise
    finally:
        _ = loop.remove_signal_handler(signal.SIGTERM)


def _cancel_listener(listener: asyncio.Task[None] | None, stopping: list[bool]) -> None:
    if not stopping[0]:
        stopping[0] = True
        if listener is not None:
            _ = listener.cancel()


async def _listen_session[TransportT: ClientTransport](
    session: Session[TransportT], agent: Agent
) -> None:
    async with session:
        await Listener(session, agent).run()


if __name__ == "__main__":
    main()
