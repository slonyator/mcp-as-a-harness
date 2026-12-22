"""Own each posted text from its start to its one outcome.

The agent starts a Task for a text, which one wait follows until the text has an
outcome; that outcome is stored, logged and published to the open streams.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from typing import final

import anyio
import logfire
from opentelemetry import context, trace
from opentelemetry.trace import SpanContext

from mcp_harness.client.agent import Agent
from mcp_harness.client.broadcast import Subscribers
from mcp_harness.client.gateway import Snapshot, TaskServer


class StoppedError(Exception):
    """The coordinator is not running."""


@final
class Coordinator:
    """Have the agent start every posted text and hold its one outcome.

    Each text has one wait that lasts until it has an outcome, then stores, logs
    and publishes it once, whether or not a stream is open. Outcomes are kept in
    memory under the id of the Task.
    """

    def __init__(
        self, server: TaskServer, agent: Agent, subscribers: Subscribers
    ) -> None:
        """Start with `agent`, follow Tasks on `server`, tell `subscribers`."""
        self._server = server
        self._agent = agent
        self._subscribers = subscribers
        self._outcomes: dict[str, Snapshot] = {}
        self._waits: dict[asyncio.Task[None], anyio.CancelScope] = {}
        self._running = False

    def running(self) -> AbstractAsyncContextManager[None]:
        """Start texts and settle them while the context is open."""
        return self._hold()

    async def start(self, text: str) -> str:
        """Have the agent start a Task for `text`, start its wait and return its id.

        The wait exists once this returns, linked to the span current at the call.

        Raises:
            StoppedError: Not running, or stopped during the start.
            NotStartedError: The agent's run started no Task.
            StartRefusedError: The server refused the start.
            UnavailableError: The server could not be reached within the bound.
        """
        link = trace.get_current_span().get_span_context()
        if not self._running:
            raise StoppedError
        task_id = await self._agent.start(text)
        if not self._running:
            raise StoppedError
        scope = anyio.CancelScope()
        wait = asyncio.create_task(self._run_wait(task_id, link, scope))
        self._waits[wait] = scope
        wait.add_done_callback(self._ended)
        return task_id

    async def read(self, task_id: str) -> Snapshot:
        """Read a posted text: its stored outcome, else working.

        The server only confirms it knows the Task. Until the outcome is stored
        no ending is reported, since the wait may still settle it otherwise.

        Raises:
            NotFoundError: This service never started it, or the server forgot it.
            UnavailableError: The server could not be reached within the bound.
        """
        _ = await self._server.read(task_id)
        outcome = self._outcomes.get(task_id)
        if outcome is not None:
            return outcome
        return Snapshot(task_id=task_id, status="working")

    async def cancel(self, task_id: str) -> None:
        """Cancel the Task; a Task that already ended keeps its outcome.

        Raises:
            NotFoundError: This service never started it, or the server forgot it.
            UnavailableError: The server could not be reached within the bound.
        """
        await self._server.cancel(task_id)

    @asynccontextmanager
    async def _hold(self) -> AsyncGenerator[None]:
        """Listen on the server; on exit end every wait and let it finish.

        A wait that already failed recorded that on its span, so it does not
        fail the exit.
        """
        async with self._server.listening():
            self._running = True
            try:
                yield
            finally:
                self._running = False
                for scope in self._waits.values():
                    scope.cancel()
                for wait in tuple(self._waits):
                    with suppress(Exception):
                        await wait

    async def _run_wait(
        self, task_id: str, link: SpanContext, scope: anyio.CancelScope
    ) -> None:
        """Settle the text, in a trace of its own linked to `link`.

        The scope sits inside the span, so ending the wait ends the span
        without an error. An unexpected error passes through after the outcome
        is closed, and stays on the span as an error.
        """
        _ = context.attach(context.Context())
        with logfire.span(
            "task wait {task_id}", task_id=task_id, _links=[(link, None)]
        ):
            with scope:
                await self._settle(task_id)
            if scope.cancelled_caught:
                logfire.warning("task wait stopped {task_id}", task_id=task_id)

    def _ended(self, wait: asyncio.Task[None]) -> None:
        """Forget the wait and retrieve its failure, already on its span."""
        del self._waits[wait]
        _ = wait.cancelled() or wait.exception()

    async def _settle(self, task_id: str) -> None:
        """See the text through to its outcome and close it with that.

        An unexpected error makes the outcome failed, and passes through once that
        is closed.
        """
        try:
            outcome = await self._server.follow(task_id)
        except Exception as error:
            reason = str(error) or type(error).__name__
            self._close(self._failed(task_id, reason))
            raise
        self._close(outcome)

    def _close(self, outcome: Snapshot) -> None:
        self._outcomes[outcome.task_id] = outcome
        if outcome.status == "completed":
            logfire.info("task result {task_id}", task_id=outcome.task_id)
        elif outcome.status == "failed":
            logfire.warning("task result failed {task_id}", task_id=outcome.task_id)
        else:
            logfire.info("task cancelled {task_id}", task_id=outcome.task_id)
        self._subscribers.publish(outcome)

    @staticmethod
    def _failed(task_id: str, error: str) -> Snapshot:
        return Snapshot(task_id=task_id, status="failed", error=error)
