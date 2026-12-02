"""PydanticAI client agent that turns user input into create_task calls."""

from dataclasses import dataclass

import httpx2
from pydantic_ai import Agent, RunContext
from pydantic_ai.capabilities import MCP
from pydantic_ai.capabilities.hooks import Hooks
from pydantic_ai.mcp import MCPToolsetClient
from pydantic_ai.models import Model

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


class AgentUnavailableError(Exception):
    """The MCP server could not be reached for an agent run."""


@dataclass(slots=True)
class CreatedTasks:
    """The per-run deps: the first task the run created, if any."""

    first: Task | None = None


_hooks: Hooks[CreatedTasks] = Hooks()


@_hooks.on.after_tool_execute(tools=[CREATE_TASK])
async def _record_created_task(
    ctx: RunContext[CreatedTasks],
    /,
    *,
    result: object,
    **_: object,
) -> object:
    """Remember the first created task.

    Async so PydanticAI runs it on the event loop, not a worker thread.
    """
    if ctx.deps.first is None:
        ctx.deps.first = Task.model_validate(result)
    return result


async def _no_headers(_ctx: RunContext[CreatedTasks]) -> None:
    """Send no extra headers.

    A function-valued `headers` makes every run open and close its own MCP
    connection, so one that died in an outage never outlives the request that
    found it.
    """


def create_agent(
    server: MCPToolsetClient, model: Model[object] | str
) -> Agent[CreatedTasks, str]:
    """Build the client agent from an MCP capability restricted to create_task."""
    return Agent(
        model,
        deps_type=CreatedTasks,
        capabilities=[
            MCP(
                url=server if isinstance(server, str) else None,
                local=None if isinstance(server, str) else server,
                allowed_tools=[CREATE_TASK],
                include_instructions=False,
                headers=_no_headers,
            ),
            _hooks,
        ],
        instructions=INSTRUCTIONS,
    )


async def handle_input(agent: Agent[CreatedTasks, str], text: str) -> Submission:
    """Run the agent for one input and return the created task and the reply."""
    created = CreatedTasks()
    try:
        result = await agent.run(text, deps=created)
    except Exception as error:
        if isinstance(error, httpx2.ConnectError) or isinstance(
            error.__cause__, httpx2.ConnectError
        ):
            raise AgentUnavailableError from error
        raise
    if created.first is None:
        msg = "The model did not create a task"
        raise NoTaskCreatedError(msg)
    return Submission(task_id=created.first.task_id, reply=result.output)
