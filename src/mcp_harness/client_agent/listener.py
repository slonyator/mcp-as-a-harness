"""Display every task.completed result received while subscribed."""

from contextlib import aclosing
from typing import TextIO

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventSubscription

from mcp_harness.contract import (
    GET_TASK,
    Task,
    get_task_arguments,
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


async def display_completions[TransportT: ClientTransport](
    client: Client[TransportT], subscription: EventSubscription, output: TextIO
) -> None:
    """Fetch and print the task behind every received task.completed event."""
    async with aclosing(aiter(subscription)) as occurrences:
        async for occurrence in occurrences:
            completed = task_completed_from(occurrence)
            arguments = get_task_arguments(completed.task_id)
            task = task_from_result(await client.call_tool(GET_TASK, arguments))
            logfire.info("task result {task_id}", task_id=task.task_id)
            _ = output.write(format_result(task))
            output.flush()
