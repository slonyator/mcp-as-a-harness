"""Display every task.completed result received while subscribed."""

from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import TextIO

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventSubscription, models

from mcp_harness.contract import (
    GET_TASK,
    TASK_COMPLETED,
    Task,
    get_task_arguments,
    subscribe,
    task_completed_from,
    task_from_result,
)


def format_result(task: Task) -> str:
    """Render a task's result for the terminal."""
    if task.result is None:
        return f"task {task.task_id} has no result\n"
    keywords = ", ".join(task.result.keywords)
    summary = task.result.summary
    return f"task {task.task_id} completed\nsummary: {summary}\nkeywords: {keywords}\n"


async def fetch_task[TransportT: ClientTransport](
    client: Client[TransportT], task_id: str
) -> Task:
    """Call get_task on the server."""
    arguments = get_task_arguments(task_id)
    return task_from_result(await client.call_tool(GET_TASK, arguments))


async def subscribe_from_now[TransportT: ClientTransport](
    client: Client[TransportT],
) -> EventSubscription:
    """Subscribe to task.completed from the server's current position.

    A push subscription opens its stream only once it is iterated. Taking the
    cursor first means no completion in between is missed.
    """
    # Polling without a cursor returns no events, only the current position.
    # `poll_events_mcp` takes an unparameterized `Client`, which strict type
    # checking rejects, so this sends the same request through the session.
    request = models.PollEventsRequest(
        params=models.PollEventsParams(name=TASK_COMPLETED)
    )
    position = await client.session.send_request(request, models.PollEventsResult)
    return subscribe(client, TASK_COMPLETED, cursor=position.cursor)


async def completed_tasks[TransportT: ClientTransport](
    client: Client[TransportT], subscription: EventSubscription
) -> AsyncGenerator[Task]:
    """Fetch and log the task behind every received task.completed event."""
    async with aclosing(aiter(subscription)) as occurrences:
        async for occurrence in occurrences:
            completed = task_completed_from(occurrence)
            task = await fetch_task(client, completed.task_id)
            logfire.info("task result {task_id}", task_id=task.task_id)
            yield task


async def display_completions[TransportT: ClientTransport](
    client: Client[TransportT], subscription: EventSubscription, output: TextIO
) -> None:
    """Fetch and print the task behind every received task.completed event."""
    async with aclosing(completed_tasks(client, subscription)) as tasks:
        async for task in tasks:
            _ = output.write(format_result(task))
            output.flush()
