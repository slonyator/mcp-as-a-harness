"""The client agent: turns user input into one started MCP Task."""

import contextlib
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Final, Protocol, final

import logfire
import pydantic_ai
from fastmcp import Client, FastMCP
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import ToolError
from opentelemetry import trace
from opentelemetry.trace import SpanContext
from pydantic import JsonValue
from pydantic_ai import ModelRetry, RunContext, UnexpectedModelBehavior
from pydantic_ai.capabilities import MCP, PrepareTools
from pydantic_ai.mcp import CallToolFunc, MCPToolset
from pydantic_ai.models import Model
from pydantic_ai.tools import ToolDefinition

from mcp_harness.client import gateway
from mcp_harness.contract import PROCESS_TASK, PROTOCOL_ERROR, Session, UnavailableError
from mcp_harness.contract.connection import LOST_ERRORS

INSTRUCTIONS = (
    "You are the client of a task harness. For every user message, call the "
    f"{PROCESS_TASK} tool exactly once, without arguments: the harness submits "
    "the message text. Then reply with one short line confirming the task ID."
)
ALREADY_STARTED: Final = "a task was already started"
_NO_ARGUMENTS: Final[dict[str, JsonValue]] = {"type": "object", "properties": {}}

type Source = str | FastMCP[None]
"""Where the agent's MCP server is: a URL, or a server in this process."""


@dataclass(frozen=True, slots=True)
class Receipt:
    """The task started for one input and the model's reply to it."""

    task_id: str
    reply: str | None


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
    so it gives the claim back and asks the model to try again. The description
    is the user's text: the model is offered no argument, and any it sends is
    dropped.
    """

    def __init__(
        self, client: Client[TransportT], text: str, start: Start, link: SpanContext
    ) -> None:
        self.client = client
        self.text = text
        self.start = start
        self.link = link
        self.claimed = False
        self.rejected = False
        self.task_id: str | None = None

    async def call(
        self,
        _ctx: RunContext[None],
        _call_tool: CallToolFunc,
        _name: str,
        _args: dict[str, JsonValue],
    ) -> str:
        """Start the Task instead of the blocking call the toolset would make."""
        if self.claimed:
            known = self.task_id
            return ALREADY_STARTED if known is None else f"{ALREADY_STARTED}: {known}"
        self.claimed = True
        try:
            self.task_id = await self.start(self.client, self.text, self.link)
        except ToolError as error:
            self.claimed = False
            self.rejected = True
            raise ModelRetry(str(error)) from error
        except PROTOCOL_ERROR as error:
            msg = "The server answered the start with an error"
            raise NoTaskCreatedError(msg) from error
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

    @staticmethod
    def _without_arguments(
        _ctx: RunContext[None], tool_defs: list[ToolDefinition]
    ) -> list[ToolDefinition]:
        return [
            replace(tool_def, parameters_json_schema=_NO_ARGUMENTS)
            for tool_def in tool_defs
        ]

    async def create(self, text: str, start: Start) -> Receipt:
        """Run the agent for one input and return the started task and the reply.

        The run connects a client of its own and offers the model only the
        processing tool, without arguments; its call starts the Task through
        `start` with `text` as the description, linked to the current span.
        Connecting, listing the tools and the start each have their own
        `gateway.TIMEOUT_SECONDS`; the model's time is never charged.

        Raises:
            UnavailableError: The MCP server could not be reached or lost the
                connection before the Task started.
            NoTaskCreatedError: The model started no task, or the server
                answered the listing or the start with an error.
        """
        timeout = gateway.TIMEOUT_SECONDS
        if isinstance(self._source, str):
            return await self._create(
                Client(self._source, init_timeout=timeout, timeout=timeout),
                text,
                start,
            )
        return await self._create(
            Client(self._source, init_timeout=timeout, timeout=timeout),
            text,
            start,
        )

    async def _create[TransportT: ClientTransport](
        self, client: Client[TransportT], text: str, start: Start
    ) -> Receipt:
        link = trace.get_current_span().get_span_context()
        run = _Run(client, text, start, link)
        toolset: MCPToolset[None] = MCPToolset(
            client, include_instructions=False, process_tool_call=run.call
        )
        capability: MCP[None] = MCP(
            local=toolset,
            allowed_tools=[PROCESS_TASK],
            include_instructions=False,
        )
        async with self._connected(toolset):
            await self._list(toolset, client)
            reply = await self._run(run, text, capability)
        if run.task_id is None:
            msg = "The model did not start a task"
            raise NoTaskCreatedError(msg)
        return Receipt(task_id=run.task_id, reply=reply)

    async def _run[TransportT: ClientTransport](
        self, run: _Run[TransportT], text: str, capability: MCP[None]
    ) -> str | None:
        """The model's reply, or None when it failed after the Task started."""
        try:
            result = await self._agent.run(
                text,
                capabilities=[capability, PrepareTools(self._without_arguments)],
            )
        except Exception as error:
            if run.task_id is None:
                if run.rejected and isinstance(error, UnexpectedModelBehavior):
                    msg = "The model did not start a task"
                    raise NoTaskCreatedError(msg) from error
                raise
            logfire.warning(
                "reply failed {task_id}", task_id=run.task_id, reason=str(error)
            )
            return None
        return result.output

    @staticmethod
    async def _list[TransportT: ClientTransport](
        toolset: MCPToolset[None], client: Client[TransportT]
    ) -> None:
        try:
            _ = await toolset.list_tools()
        except LOST_ERRORS as error:
            answered = isinstance(error, PROTOCOL_ERROR) and not (
                Session.lost(error) or not client.is_connected()
            )
            if answered:
                msg = "The server answered the tool listing with an error"
                raise NoTaskCreatedError(msg) from error
            raise UnavailableError from error

    @staticmethod
    @asynccontextmanager
    async def _connected(toolset: MCPToolset[None]) -> AsyncGenerator[None]:
        """Hold `toolset` open for one run.

        A connect or handshake that fails because the server is gone is
        `UnavailableError`. Leaving a connection the server cut raises too, and by
        then the run's outcome is decided, so a loss on exit is dropped.
        """
        try:
            _ = await toolset.__aenter__()
        except LOST_ERRORS as error:
            raise UnavailableError from error
        try:
            yield
        finally:
            with contextlib.suppress(*LOST_ERRORS):
                _ = await toolset.__aexit__(None, None, None)
