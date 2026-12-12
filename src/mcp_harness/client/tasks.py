"""The client agent: turns user input into one started MCP Task."""

from dataclasses import dataclass
from typing import Final, Protocol, final

import httpx2
import pydantic_ai
from fastmcp import Client, FastMCP
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from opentelemetry import trace
from opentelemetry.trace import SpanContext
from pydantic import JsonValue
from pydantic_ai import ModelRetry, RunContext
from pydantic_ai.capabilities import MCP
from pydantic_ai.mcp import CallToolFunc, MCPToolset
from pydantic_ai.models import Model

from mcp_harness.contract import PROCESS_TASK, UnavailableError

INSTRUCTIONS = (
    "You are the client of a task harness. For every user message, call the "
    f"{PROCESS_TASK} tool exactly once with the full message text as the "
    "description, then reply with one short line confirming the task ID."
)
ALREADY_STARTED: Final = "a task was already started"
INIT_TIMEOUT_SECONDS: Final = 5.0
"""How long a POST's client waits for the MCP handshake."""
READ_TIMEOUT_SECONDS: Final = 300.0
"""How long a POST's client waits for the answer to one request."""

type Source = str | FastMCP[None]
"""Where the agent's MCP server is: a URL, or a server in this process."""


@dataclass(frozen=True, slots=True)
class Receipt:
    """The task started for one input and the model's reply to it."""

    task_id: str
    reply: str


class NoTaskCreatedError(Exception):
    """The model finished its run without starting a task."""


class Start(Protocol):
    """Starts a Task on a client and follows it; returns the Task's id."""

    async def __call__[TransportT: ClientTransport](
        self, client: Client[TransportT], description: str, link: SpanContext
    ) -> str:
        """Start the Task described by `description` on `client`."""
        ...


@final
class _Run[TransportT: ClientTransport]:
    """One run's tool hook: the first call starts the Task, later ones nothing.

    The start is claimed before it is awaited, so parallel calls in one
    response start nothing either. A start the server rejects created no Task,
    so it gives the claim back and asks the model to try again.
    """

    def __init__(
        self, client: Client[TransportT], start: Start, link: SpanContext
    ) -> None:
        self.client = client
        self.start = start
        self.link = link
        self.claimed = False
        self.task_id: str | None = None

    async def call(
        self,
        _ctx: RunContext[None],
        _call_tool: CallToolFunc,
        _name: str,
        args: dict[str, JsonValue],
    ) -> str:
        """Start the Task instead of the blocking call the toolset would make."""
        if self.claimed:
            known = self.task_id
            return ALREADY_STARTED if known is None else f"{ALREADY_STARTED}: {known}"
        self.claimed = True
        description = args.get("description", "")
        try:
            self.task_id = await self.start(self.client, str(description), self.link)
        except ToolError as error:
            self.claimed = False
            raise ModelRetry(str(error)) from error
        return f"task {self.task_id} started"


@final
class Agent:
    """The client agent: a model that can only start the processing Task."""

    def __init__[ClientT](self, source: Source, model: Model[ClientT] | str) -> None:
        """Build the agent once; each run gets its own MCP connection."""
        self._source = source
        self._agent: pydantic_ai.Agent[None, str] = pydantic_ai.Agent(
            model, instructions=INSTRUCTIONS
        )

    async def create(self, text: str, start: Start) -> Receipt:
        """Run the agent for one input and return the started task and the reply.

        The run connects a client of its own and offers the model only the
        processing tool, whose call starts the Task through `start`, linked to
        the current span.

        Raises:
            UnavailableError: The MCP server could not be reached.
            NoTaskCreatedError: The model started no task.
        """
        if isinstance(self._source, str):
            return await self._create(
                Client(
                    self._source,
                    init_timeout=INIT_TIMEOUT_SECONDS,
                    timeout=READ_TIMEOUT_SECONDS,
                ),
                text,
                start,
            )
        return await self._create(
            Client(
                self._source,
                init_timeout=INIT_TIMEOUT_SECONDS,
                timeout=READ_TIMEOUT_SECONDS,
            ),
            text,
            start,
        )

    async def _create[TransportT: ClientTransport](
        self, client: Client[TransportT], text: str, start: Start
    ) -> Receipt:
        link = trace.get_current_span().get_span_context()
        run = _Run(client, start, link)
        toolset: MCPToolset[None] = MCPToolset(
            client, include_instructions=False, process_tool_call=run.call
        )
        capability: MCP[None] = MCP(
            local=toolset, allowed_tools=[PROCESS_TASK], include_instructions=False
        )
        try:
            async with toolset:
                result = await self._agent.run(text, capabilities=[capability])
        except Exception as error:
            if isinstance(error, httpx2.ConnectError) or isinstance(
                error.__cause__, httpx2.ConnectError
            ):
                raise UnavailableError from error
            raise
        if run.task_id is None:
            msg = "The model did not start a task"
            raise NoTaskCreatedError(msg)
        return Receipt(task_id=run.task_id, reply=result.output)
