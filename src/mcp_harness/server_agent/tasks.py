"""Process one created task with the skill."""

from typing import Final, final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import FastMCPError
from fastmcp_events import EventOccurrence
from pydantic_ai import Agent as ModelAgent
from pydantic_ai.models import Model

from mcp_harness.contract import (
    COMPLETE_TASK,
    GET_TASK,
    SKILL_URI,
    TASK_CREATED,
    TaskResult,
    complete_task_arguments,
    get_task_arguments,
    skill_instructions,
    task_created_from,
    task_from_result,
)

TASK_ERRORS: Final = (RuntimeError, ValueError, FastMCPError)
"""Failures of one task.

Agent and model errors are RuntimeErrors, invalid data and skills are
ValueErrors, and failed tool calls raise ToolError.
"""


@final
class Agent:
    """Runs a model over a task; the instructions arrive with each run."""

    def __init__(self, model: str | Model[None]) -> None:
        """Wrap a Pydantic AI agent that returns a task result."""
        self._agent = ModelAgent(model, output_type=TaskResult)

    async def process[TransportT: ClientTransport](
        self, client: Client[TransportT], occurrence: EventOccurrence
    ) -> None:
        """Complete the created task unless it is already completed.

        A failure of the task is logged and leaves the task pending.
        """
        try:
            await self._complete(client, occurrence)
        except TASK_ERRORS:
            logfire.exception("task failed {task_id}", task_id=occurrence.event_id)

    async def _complete[TransportT: ClientTransport](
        self, client: Client[TransportT], occurrence: EventOccurrence
    ) -> None:
        task_id = task_created_from(occurrence).task_id
        logfire.info(
            "event received {event_type} {task_id}",
            event_type=TASK_CREATED,
            task_id=task_id,
        )
        task = task_from_result(
            await client.call_tool(GET_TASK, get_task_arguments(task_id))
        )
        if task.status == "completed":
            logfire.info("task skipped {task_id} already completed", task_id=task_id)
            return
        instructions = skill_instructions(await client.read_skill(SKILL_URI))
        logfire.info(
            "skill loaded {skill_uri} for {task_id}",
            skill_uri=SKILL_URI,
            task_id=task_id,
        )
        with logfire.span("agent run {task_id}", task_id=task_id):
            run = await self._agent.run(task.description, instructions=instructions)
        _ = await client.call_tool(
            COMPLETE_TASK, complete_task_arguments(task_id, run.output)
        )
