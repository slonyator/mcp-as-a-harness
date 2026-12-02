"""An in-memory completion source and its subscriptions, driven by a test."""

import asyncio
from collections.abc import AsyncGenerator
from typing import Final, final

from mcp_harness.client_agent.completion_source import TaskNotFoundError
from mcp_harness.client_agent.connection import McpUnavailableError
from mcp_harness.contract import Task, TaskResult
from tests.conftest import EVENT_TIMEOUT

RESULT: Final = TaskResult(summary="Done.", keywords=["one", "two", "three"])


@final
class Ended:
    """The marker that closes a subscription's queue."""

    def __init__(self, error: Exception | None) -> None:
        self.error = error


@final
class InMemorySubscription:
    """A subscription that buffers every task ID published after it was made."""

    def __init__(self) -> None:
        self.closed = False
        self.ended = False
        self.queue: asyncio.Queue[str | Ended] = asyncio.Queue()

    def deliver(self, task_id: str) -> None:
        """Queue `task_id` unless the subscription already ended."""
        if not self.ended:
            self.queue.put_nowait(task_id)

    def end(self, error: Exception | None = None) -> None:
        """End the subscription after what is queued, with `error` if given."""
        self.ended = True
        self.queue.put_nowait(Ended(error))

    async def __aiter__(self) -> AsyncGenerator[str]:
        """Yield the queued task IDs, then raise the end's error or stop."""
        try:
            while True:
                item = await self.queue.get()
                if isinstance(item, Ended):
                    if item.error is not None:
                        raise item.error
                    return
                yield item
        finally:
            self.closed = True


@final
class InMemoryCompletionSource:
    """A completion source whose tasks and completions a test controls."""

    def __init__(self) -> None:
        self.tasks: dict[str, Task] = {}
        self.get_calls: list[str] = []
        self.subscriptions: list[InMemorySubscription] = []
        self.resumed_from: list[str | None] = []
        self.resume_failures = 0
        self._fetch_errors: dict[str, Exception] = {}
        self._fetch_gate: asyncio.Event | None = None
        self._subscribe_gate: asyncio.Event | None = None
        self._subscribed = asyncio.Event()

    def complete(self, task_id: str, description: str = "Some text.") -> Task:
        """Store the completed task, then publish its ID."""
        task = Task(
            task_id=task_id,
            description=description,
            status="completed",
            result=RESULT,
        )
        self.tasks[task_id] = task
        self.publish(task_id)
        return task

    async def wait_for_subscriptions(self, count: int) -> None:
        """Wait until `count` subscriptions exist."""
        async with asyncio.timeout(EVENT_TIMEOUT):
            while len(self.subscriptions) < count:
                self._subscribed.clear()
                _ = await self._subscribed.wait()

    def publish(self, task_id: str) -> None:
        """Deliver `task_id` to every live subscription."""
        for subscription in self.subscriptions:
            subscription.deliver(task_id)

    def fail_fetch(self, task_id: str, error: Exception) -> None:
        """Make `get_task` raise `error` for `task_id`."""
        self._fetch_errors[task_id] = error

    def hold_fetch(self) -> asyncio.Event:
        """Make `get_task` wait until the returned event is set."""
        self._fetch_gate = asyncio.Event()
        return self._fetch_gate

    def hold_subscribe(self) -> asyncio.Event:
        """Make later `subscribe_from_now` calls wait until the event is set."""
        self._subscribe_gate = asyncio.Event()
        return self._subscribe_gate

    async def get_task(self, task_id: str) -> Task:
        """Return the stored task, or raise what the test scripted."""
        self.get_calls.append(task_id)
        if self._fetch_gate is not None:
            _ = await self._fetch_gate.wait()
        if task_id in self._fetch_errors:
            raise self._fetch_errors[task_id]
        if task_id not in self.tasks:
            msg = f"Unknown task_id: {task_id}"
            raise TaskNotFoundError(msg)
        return self.tasks[task_id]

    async def subscribe_from_now(self) -> InMemorySubscription:
        """Subscribe to every ID published from now on."""
        if self._subscribe_gate is not None:
            _ = await self._subscribe_gate.wait()
        subscription = InMemorySubscription()
        self.subscriptions.append(subscription)
        self._subscribed.set()
        return subscription

    async def resume(self, cursor: str | None) -> InMemorySubscription:
        """Subscribe again, recording the cursor; fail while failures are scripted."""
        self.resumed_from.append(cursor)
        if self.resume_failures > 0:
            self.resume_failures -= 1
            raise McpUnavailableError
        subscription = InMemorySubscription()
        self.subscriptions.append(subscription)
        self._subscribed.set()
        return subscription
