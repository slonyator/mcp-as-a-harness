"""Run the event agent: `python -m mcp_harness.server_agent`."""

import asyncio
import os
import signal
from functools import partial
from typing import Final, cast, final

import logfire
from fastmcp.client.transports import ClientTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension
from pydantic_ai.exceptions import UserError

from mcp_harness import telemetry
from mcp_harness.contract import (
    CLAIM_TASK,
    COMPLETE_TASK,
    FAIL_TASK,
    PROTOCOL_ERROR,
    Session,
    UnavailableError,
)
from mcp_harness.server_agent.events import Listener
from mcp_harness.server_agent.settings import InvalidError, Settings
from mcp_harness.server_agent.tasks import TASK_ERRORS, Worker

EXPECTED_OUTCOMES: Final = (
    telemetry.Outcome("events/stream", "-32000"),
    *(
        outcome
        for tool in (COMPLETE_TASK, FAIL_TASK)
        for outcome in (
            telemetry.Outcome(
                name=f"tools/call {tool}",
                message="task .+ is (not waiting|claimed by another worker)",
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
    telemetry.Outcome(name=f"MCP send tools/call {CLAIM_TASK}", raised=(TimeoutError,)),
    telemetry.Outcome(
        within="event agent task {task_id}", raised=(asyncio.CancelledError,)
    ),
    telemetry.Outcome(within="skill selection {task_id}", raised=TASK_ERRORS),
    telemetry.Outcome(within="agent run {task_id}", raised=TASK_ERRORS),
)
"""What the event agent handles itself, so it exports as a warning.

A server restart closes the task.created stream, and the listener resumes. A
claim whose answer runs out of time is claimed again on a new session. A
hand-back the server rejects as no longer waiting or claimed by another
worker, or that is cut, refused or
runs out of time, is logged and skipped. A run that fails with a caught type is
handed back as a failure and logged once, so the spans of its selection and of
its run are no error.
"""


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
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    session = Session(
        partial(Session.http, settings.mcp_url, *extensions),
        attempts=settings.connect_attempts,
    )

    async def listen() -> None:
        await _Stoppable(session, worker).run()

    try:
        with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
            asyncio.run(listen())
    except UnavailableError as error:
        raise SystemExit(str(error)) from error
    finally:
        service.flush()


@final
class _Stoppable[TransportT: ClientTransport]:
    """Listen until the process is told to stop with SIGTERM.

    The signal cancels the listener once. A cancel that was not a stop still
    propagates, and the signal handler is removed on the way out.
    """

    def __init__(self, session: Session[TransportT], worker: Worker) -> None:
        self._session = session
        self._worker = worker
        self._stopping = False

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        task = cast("asyncio.Task[None]", asyncio.current_task())
        loop.add_signal_handler(signal.SIGTERM, self._cancel, task)
        try:
            await self._listen()
        except asyncio.CancelledError:
            if not self._stopping:
                raise
        except Exception as error:
            logfire.error("event agent failed", error_type=type(error).__qualname__)
            raise
        finally:
            _ = loop.remove_signal_handler(signal.SIGTERM)

    def _cancel(self, listener: asyncio.Task[None]) -> None:
        if not self._stopping:
            self._stopping = True
            logfire.info("event agent stopping")
            _ = listener.cancel()

    async def _listen(self) -> None:
        async with self._session:
            await Listener(self._session, self._worker).run()


if __name__ == "__main__":
    main()
