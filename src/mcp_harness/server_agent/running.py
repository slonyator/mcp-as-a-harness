"""Run the event agent against one MCP server until it is told to stop."""

import asyncio
import signal
from contextlib import AbstractAsyncContextManager
from typing import Final, Protocol, cast, final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension
from mcp.client.extension import ClientExtension

from mcp_harness import telemetry
from mcp_harness.contract import (
    CLAIM_WORK,
    PROTOCOL_ERROR,
    REPORT_FAILURE,
    SUBMIT_RESULT,
    Refusal,
    Session,
    WorkerRole,
)
from mcp_harness.server_agent.events import Listener
from mcp_harness.server_agent.tasks import TASK_ERRORS, Worker

EXPECTED_OUTCOMES: Final = (
    telemetry.Outcome("events/stream", "-32000"),
    *(
        outcome
        for tool in (SUBMIT_RESULT, REPORT_FAILURE)
        for outcome in (
            telemetry.Outcome(
                name=f"tools/call {tool}",
                message=Refusal.pattern(),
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
    telemetry.Outcome(name=f"MCP send tools/call {CLAIM_WORK}", raised=(TimeoutError,)),
    telemetry.Outcome(
        within="event agent task {task_id}", raised=(asyncio.CancelledError,)
    ),
    telemetry.Outcome(within="skill selection {task_id}", raised=TASK_ERRORS),
    telemetry.Outcome(within="agent run {task_id}", raised=TASK_ERRORS),
)
"""What the event agent handles itself, so it exports as a warning.

A server restart closes the work.available stream, and the listener resumes. A
claim whose answer runs out of time is claimed again on a new session. A
hand-back the server rejects as no longer waiting or claimed by another
worker, or that is cut, refused or runs out of time, is logged and skipped. A
run that fails with a caught type is handed back as a failure and logged once,
so the spans of its selection and of its run are no error.
"""


class Connect[TransportT: ClientTransport](Protocol):
    """Open a client of the MCP server with the extensions the agent needs."""

    def __call__(
        self, *extensions: ClientExtension
    ) -> AbstractAsyncContextManager[Client[TransportT]]:
        """Connect a client with `extensions`."""
        ...


@final
class Loop[TransportT: ClientTransport]:
    """Listen until the process is told to stop with SIGTERM.

    The session connects with the Events and Skills extensions, and as a
    worker's, through `connect`. The signal cancels the listener once. A
    cancel that was not a stop still propagates, and the signal handler is
    removed on the way out.
    """

    def __init__(
        self, connect: Connect[TransportT], worker: Worker, *, attempts: int
    ) -> None:
        """Connect with `connect`, trying up to `attempts` times each round."""
        self._session = Session(
            lambda: connect(
                EventsClientExtension(), SkillsClientExtension(), WorkerRole()
            ),
            attempts=attempts,
        )
        self._worker = worker
        self._stopping = False

    async def run(self) -> None:
        """Run the listener on a session, expecting the outcomes it handles."""
        loop = asyncio.get_running_loop()
        task = cast("asyncio.Task[None]", asyncio.current_task())
        loop.add_signal_handler(signal.SIGTERM, self._cancel, task)
        try:
            with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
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
