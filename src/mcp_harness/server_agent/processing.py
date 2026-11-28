"""Process one task.created occurrence: fetch the task and skill, run, complete."""

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventOccurrence
from pydantic_ai import Agent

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

type TaskAgent = Agent[None, TaskResult]


def build_agent(model: str) -> TaskAgent:
    """Build the task agent; its instructions arrive with each run."""
    return Agent(model, output_type=TaskResult)


async def process_task_created[TransportT: ClientTransport](
    client: Client[TransportT], occurrence: EventOccurrence, agent: TaskAgent
) -> None:
    """Complete the created task unless it is already completed."""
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
        "skill loaded {skill_uri} for {task_id}", skill_uri=SKILL_URI, task_id=task_id
    )
    with logfire.span("agent run {task_id}", task_id=task_id):
        run = await agent.run(task.description, instructions=instructions)
    _ = await client.call_tool(
        COMPLETE_TASK, complete_task_arguments(task_id, run.output)
    )
