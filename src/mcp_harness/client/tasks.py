"""The client agent: turns user input into create_task calls."""

from dataclasses import dataclass
from types import TracebackType
from typing import Self, final

import httpx2
import pydantic_ai
from pydantic import JsonValue
from pydantic_ai import RunContext
from pydantic_ai.capabilities import MCP
from pydantic_ai.capabilities.hooks import Hooks
from pydantic_ai.mcp import MCPToolsetClient
from pydantic_ai.messages import ToolCallPart
from pydantic_ai.models import Model
from pydantic_ai.tools import ToolDefinition

from mcp_harness.client.events import UnavailableError
from mcp_harness.contract import CREATE_TASK, Task

INSTRUCTIONS = (
    "You are the client of a task harness. For every user message, call the "
    f"{CREATE_TASK} tool exactly once with the full message text as the "
    "description, then reply with one short line confirming the task ID."
)


@dataclass(frozen=True, slots=True)
class Receipt:
    """The task created for one input and the model's reply to it."""

    task_id: str
    reply: str


class NoTaskCreatedError(Exception):
    """The model finished its run without a successful create_task call."""


@dataclass(slots=True)
class _CreatedTasks:
    """The per-run deps: the first task the run created, if any."""

    first: Task | None = None


@final
class Agent:
    """The client agent: a model restricted to the create_task tool."""

    def __init__[ClientT](
        self, server: MCPToolsetClient, model: Model[ClientT] | str
    ) -> None:
        """Build the agent from an MCP capability restricted to create_task."""
        hooks: Hooks[_CreatedTasks] = Hooks()
        _ = hooks.on.after_tool_execute(tools=[CREATE_TASK])(self._record_created_task)
        self._agent: pydantic_ai.Agent[_CreatedTasks, str] = pydantic_ai.Agent(
            model,
            deps_type=_CreatedTasks,
            capabilities=[
                MCP(
                    url=server if isinstance(server, str) else None,
                    local=None if isinstance(server, str) else server,
                    allowed_tools=[CREATE_TASK],
                    include_instructions=False,
                    headers=self._no_headers,
                ),
                hooks,
            ],
            instructions=INSTRUCTIONS,
        )

    async def __aenter__(self) -> Self:
        """Enter the underlying agent, which opens its MCP connection."""
        _ = await self._agent.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None:
        """Leave the underlying agent."""
        return await self._agent.__aexit__(exc_type, exc, traceback)

    async def create(self, text: str) -> Receipt:
        """Run the agent for one input and return the created task and the reply.

        Raises:
            UnavailableError: The MCP server could not be reached.
            NoTaskCreatedError: The model created no task.
        """
        created = _CreatedTasks()
        try:
            result = await self._agent.run(text, deps=created)
        except Exception as error:
            if isinstance(error, httpx2.ConnectError) or isinstance(
                error.__cause__, httpx2.ConnectError
            ):
                raise UnavailableError from error
            raise
        if created.first is None:
            msg = "The model did not create a task"
            raise NoTaskCreatedError(msg)
        return Receipt(task_id=created.first.task_id, reply=result.output)

    @staticmethod
    async def _record_created_task(
        ctx: RunContext[_CreatedTasks],
        /,
        *,
        result: JsonValue,
        **_: ToolCallPart[JsonValue] | ToolDefinition | dict[str, JsonValue],
    ) -> JsonValue:
        """Remember the first created task.

        Async so PydanticAI runs it on the event loop, not a worker thread.
        """
        if ctx.deps.first is None:
            ctx.deps.first = Task.model_validate(result)
        return result

    @staticmethod
    async def _no_headers(_ctx: RunContext[_CreatedTasks]) -> None:
        """Send no extra headers.

        A function-valued `headers` makes every run open and close its own MCP
        connection, so one that died in an outage never outlives the request that
        found it.
        """
