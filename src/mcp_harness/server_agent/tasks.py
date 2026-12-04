"""Process one created task with the skill."""

from typing import final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from pydantic_ai import Agent as ModelAgent
from pydantic_ai.models import Model

from mcp_harness.contract import (
    COMPLETE_TASK,
    GET_TASK,
    SKILL_URI,
    TaskResult,
    complete_task_arguments,
    get_task_arguments,
    skill_instructions,
    task_from_result,
)


@final
class Agent:
    """Runs a model over a task; the instructions arrive with each run."""

    def __init__(self, model: str | Model[None]) -> None:
        """Wrap a Pydantic AI agent that returns a task result."""
        self._agent = ModelAgent(model, output_type=TaskResult)

    async def process[TransportT: ClientTransport](
        self, client: Client[TransportT], task_id: str
    ) -> None:
        """Complete the task unless it is already completed."""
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
