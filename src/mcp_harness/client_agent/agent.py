"""PydanticAI client agent that turns user input into create_task calls."""

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Final

from pydantic import BaseModel, TypeAdapter
from pydantic_ai import Agent, RunContext
from pydantic_ai.mcp import MCPToolset, MCPToolsetClient
from pydantic_ai.messages import ModelMessage
from pydantic_ai.models import Model
from pydantic_ai.tools import ToolDefinition

from mcp_harness.contract import CREATE_TASK, Task

INSTRUCTIONS = (
    "You are the client of a task harness. For every user message, call the "
    f"{CREATE_TASK} tool exactly once with the full message text as the "
    "description, then reply with one short line confirming the task ID."
)


@dataclass(frozen=True, slots=True)
class Submission:
    """The task created for one input and the model's reply to it."""

    task_id: str
    reply: str


class NoTaskCreatedError(Exception):
    """The model finished its run without a successful create_task call."""


class _CreatedTask(BaseModel):
    content: Task


_CREATE_TASK_RETURN: Final = TypeAdapter(_CreatedTask)


def _only_create_task(_ctx: RunContext[None], tool: ToolDefinition) -> bool:
    return tool.name == CREATE_TASK


def create_agent(
    server: MCPToolsetClient, model: Model[object] | str
) -> Agent[None, str]:
    """Build the client agent with an MCP toolset restricted to create_task."""
    toolset: MCPToolset[None] = MCPToolset(server)
    return Agent(
        model,
        deps_type=type(None),
        instructions=INSTRUCTIONS,
        toolsets=[toolset.filtered(_only_create_task)],
    )


def _created_task_ids(messages: Iterable[ModelMessage]) -> Iterable[str]:
    """Read the task IDs from the successful create_task results."""
    for message in messages:
        for part in message.parts:
            if part.part_kind == "tool-return" and part.tool_name == CREATE_TASK:
                created = _CREATE_TASK_RETURN.validate_python(
                    part, from_attributes=True
                )
                yield created.content.task_id


async def handle_input(agent: Agent[None, str], text: str) -> Submission:
    """Run the agent for one input and return the created task and the reply."""
    result = await agent.run(text)
    task_id = next(iter(_created_task_ids(result.new_messages())), None)
    if task_id is None:
        msg = "The model did not create a task"
        raise NoTaskCreatedError(msg)
    return Submission(task_id=task_id, reply=result.output)
