"""Own each posted text from its start to its one outcome.

A text starts a Task, which one wait follows, reviews and revises until the text
has an outcome; that outcome is stored, logged and published to the open streams.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from typing import final

import anyio
import logfire
from fastmcp.exceptions import ToolError
from opentelemetry import context, trace
from opentelemetry.trace import SpanContext

from mcp_harness.client.broadcast import Subscribers
from mcp_harness.client.gateway import NotFoundError, Snapshot, TaskServer
from mcp_harness.client.review import Accepted, Reviewer, RevisionRequested, Verdict
from mcp_harness.contract import PROTOCOL_ERROR, TaskResult, UnavailableError


class StoppedError(Exception):
    """The coordinator is not running."""


@final
class _Work:
    """One posted text whose outcome is not yet known."""

    def __init__(self, text: str) -> None:
        self.text = text
        self.scope = anyio.CancelScope()
        self.revision_id: str | None = None


@final
class Coordinator:
    """Start every posted text, review its result and hold its one outcome.

    Each text has one wait that lasts until it has an outcome, then stores, logs
    and publishes it once, whether or not a stream is open. A completed Task's
    result is reviewed once; a requested revision is a second Task, never
    reviewed itself. Outcomes are kept in memory under the id of the original
    Task.
    """

    def __init__(
        self, server: TaskServer, reviewer: Reviewer, subscribers: Subscribers
    ) -> None:
        """Follow Tasks on `server`, review with `reviewer`, tell `subscribers`."""
        self._server = server
        self._reviewer = reviewer
        self._subscribers = subscribers
        self._open: dict[str, _Work] = {}
        self._outcomes: dict[str, Snapshot] = {}
        self._waits: dict[asyncio.Task[None], anyio.CancelScope] = {}
        self._running = False

    def running(self) -> AbstractAsyncContextManager[None]:
        """Start texts and settle them while the context is open."""
        return self._hold()

    async def start(self, text: str) -> str:
        """Start a Task for `text`, start its wait and return its id.

        The wait exists once this returns, linked to the span current at the call.

        Raises:
            StoppedError: Not running, or stopped during the start.
        """
        link = trace.get_current_span().get_span_context()
        if not self._running:
            raise StoppedError
        task_id = await self._server.start(text)
        if not self._running:
            raise StoppedError
        self._open[task_id] = _Work(text)
        scope = anyio.CancelScope()
        wait = asyncio.create_task(self._run_wait(task_id, link, scope))
        self._waits[wait] = scope
        wait.add_done_callback(self._ended)
        return task_id

    async def read(self, task_id: str) -> Snapshot:
        """Read a posted text: its stored outcome, else the Task's status.

        A completed Task whose work is still open reads as working.

        Raises:
            NotFoundError: This service never started it, or the server forgot it.
            UnavailableError: The server could not be reached within the bound.
        """
        snapshot = await self._server.read(task_id)
        outcome = self._outcomes.get(task_id)
        if outcome is not None:
            return outcome
        if snapshot.status == "completed" and task_id in self._open:
            return Snapshot(task_id=task_id, status="working")
        return snapshot

    async def cancel(self, task_id: str) -> None:
        """Cancel the Task and stop whatever is still open for its text.

        Raises:
            NotFoundError: This service never started it, or the server forgot it.
            UnavailableError: The server could not be reached within the bound.
        """
        await self._server.cancel(task_id)
        work = self._open.get(task_id)
        if work is None:
            return
        if work.revision_id is not None:
            await self._server.cancel(work.revision_id)
        work.scope.cancel()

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
            outcome = await self._settled(task_id, self._open[task_id])
        except Exception as error:
            reason = str(error) or type(error).__name__
            self._close(self._failed(task_id, reason))
            raise
        self._close(outcome)

    def _close(self, outcome: Snapshot) -> None:
        self._outcomes[outcome.task_id] = outcome
        del self._open[outcome.task_id]
        if outcome.status == "completed":
            logfire.info("task result {task_id}", task_id=outcome.task_id)
        elif outcome.status == "failed":
            logfire.warning("task result failed {task_id}", task_id=outcome.task_id)
        else:
            logfire.info("task cancelled {task_id}", task_id=outcome.task_id)
        self._subscribers.publish(outcome)

    async def _settled(self, task_id: str, work: _Work) -> Snapshot:
        first = await self._followed(task_id)
        if first.result is None:
            return first
        verdict = await self._reviewed(task_id, work, first.result)
        if work.scope.cancel_called:
            return self._cancelled(task_id)
        if isinstance(verdict, RevisionRequested):
            return await self._revised(task_id, work, verdict.feedback)
        if isinstance(verdict, Accepted):
            logfire.info("review accepted {task_id}", task_id=task_id)
            return first
        return self._failed(task_id, f"review failed: {verdict}")

    async def _reviewed(
        self, task_id: str, work: _Work, result: TaskResult
    ) -> Verdict | str:
        """The verdict on `result`, or why the review failed.

        A DELETE stops the review, which then answers an empty reason.
        """
        answer: Verdict | BaseException | None = None
        with logfire.span("task review {task_id}", task_id=task_id), work.scope:
            [answer] = await asyncio.gather(
                self._reviewer.review(work.text, result), return_exceptions=True
            )
        if answer is None:
            return ""
        if isinstance(answer, BaseException):
            reason = self._reason(answer)
            logfire.warning("review failed {task_id}", task_id=task_id, reason=reason)
            return reason
        return answer

    async def _revised(self, task_id: str, work: _Work, feedback: str) -> Snapshot:
        """Run one revision; a DELETE that stopped the work decides over it."""
        logfire.info("revision requested {task_id}", task_id=task_id, feedback=feedback)
        revision = await self._revision(task_id, work, feedback)
        if work.scope.cancel_called or revision.status == "cancelled":
            return self._cancelled(task_id)
        if revision.result is not None:
            return self._completed(task_id, revision.result)
        reason = revision.error or ""
        self._revision_failed(task_id, work.revision_id, reason)
        return self._failed(task_id, f"revision failed: {reason}")

    async def _revision(self, task_id: str, work: _Work, feedback: str) -> Snapshot:
        """Start the revision and follow it, unless a DELETE came during the start.

        A server that fails either of the two reads as a failed revision.
        """
        try:
            work.revision_id = await self._server.revise(task_id, feedback)
            logfire.info(
                "revision started {task_id}",
                task_id=task_id,
                revision_id=work.revision_id,
            )
            if work.scope.cancel_called:
                await self._server.cancel(work.revision_id)
                return self._cancelled(work.revision_id)
            return await self._followed(work.revision_id)
        except (UnavailableError, NotFoundError, ToolError, PROTOCOL_ERROR) as error:
            return self._failed(task_id, self._reason(error))

    async def _followed(self, task_id: str) -> Snapshot:
        return await self._server.follow(
            task_id, lost=self._lost(task_id), woken=self._woken(task_id)
        )

    @staticmethod
    def _revision_failed(task_id: str, revision_id: str | None, reason: str) -> None:
        if revision_id is None:
            logfire.warning("revision failed {task_id}", task_id=task_id, reason=reason)
        else:
            logfire.warning(
                "revision failed {task_id}",
                task_id=task_id,
                reason=reason,
                revision_id=revision_id,
            )

    @staticmethod
    def _reason(error: BaseException) -> str:
        cause = error.__cause__ if isinstance(error.__cause__, Exception) else error
        return str(cause) or type(cause).__name__

    @staticmethod
    def _completed(task_id: str, result: TaskResult) -> Snapshot:
        return Snapshot(task_id=task_id, status="completed", result=result)

    @staticmethod
    def _cancelled(task_id: str) -> Snapshot:
        return Snapshot(task_id=task_id, status="cancelled")

    @staticmethod
    def _failed(task_id: str, error: str) -> Snapshot:
        return Snapshot(task_id=task_id, status="failed", error=error)

    @staticmethod
    def _woken(task_id: str) -> Callable[[str], None]:
        def log(event_type: str) -> None:
            logfire.info("task woken {task_id}", task_id=task_id, event_type=event_type)

        return log

    @staticmethod
    def _lost(task_id: str) -> Callable[[Exception], None]:
        def log(_error: Exception) -> None:
            logfire.warning("task connection lost {task_id}", task_id=task_id)

        return log
