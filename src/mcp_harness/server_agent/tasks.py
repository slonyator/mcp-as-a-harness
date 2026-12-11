"""Process one created task with the skill and hand its outcome back."""

from typing import Final, final

import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp.exceptions import FastMCPError
from fastmcp_events import EventOccurrence
from mcp.types import TextContent
from pydantic import JsonValue
from pydantic_ai import Agent as ModelAgent
from pydantic_ai.models import Model

from mcp_harness.contract import (
    COMPLETE_TASK,
    FAIL_TASK,
    SKILL_URI,
    TASK_CREATED,
    TaskResult,
    complete_task_arguments,
    fail_task_arguments,
    is_loss,
    skill_instructions,
    task_created_from,
)
from mcp_harness.contract.connection import LOST_ERRORS

TASK_ERRORS: Final = (RuntimeError, ValueError, FastMCPError)
"""Failures of one task.

Agent and model errors are RuntimeErrors, invalid data and skills are
ValueErrors, and failed tool calls raise ToolError.
"""

HAND_BACK_TIMEOUT_SECONDS: Final = 10.0
"""The bound of one hand-back call; the session itself has no request timeout."""

type _HandBack = tuple[str, dict[str, JsonValue]]


@final
class Agent:
    """Runs a model over a task; the instructions arrive with each run."""

    def __init__(
        self,
        model: str | Model[None],
        *,
        hand_back_seconds: float = HAND_BACK_TIMEOUT_SECONDS,
    ) -> None:
        """Wrap a Pydantic AI agent that returns a task result."""
        self._agent = ModelAgent(model, output_type=TaskResult)
        self._hand_back_seconds = hand_back_seconds

    async def process[TransportT: ClientTransport](
        self, client: Client[TransportT], occurrence: EventOccurrence
    ) -> None:
        """Run the created task and hand its outcome back to the server.

        A successful run is handed back as its result, a failed run as its
        message. A hand-back the server rejects because the task is no longer
        waiting is a warning; any other tool error result on it is an error.
        A hand-back that fails on the connection, or runs out of time, is a
        warning too and is not retried: it does not raise, so the session never
        runs the step, and the model, again.

        Raises:
            MCPError: The server answered the hand-back with any other protocol
                error, which ends the consumer.
        """
        task_id = occurrence.event_id
        tool, arguments = await self._run(client, occurrence, task_id)
        try:
            result = await client.call_tool(
                tool,
                arguments,
                timeout=self._hand_back_seconds,
                raise_on_error=False,
            )
        except LOST_ERRORS as error:
            if client.is_connected() and not is_loss(error):
                raise
            logfire.warning(
                "hand-back failed {task_id}", task_id=task_id, reason=str(error)
            )
            return
        if not result.is_error:
            return
        reason = " ".join(
            block.text for block in result.content if isinstance(block, TextContent)
        )
        if reason == f"task {task_id} is not waiting":
            logfire.warning(
                "hand-back rejected {task_id}", task_id=task_id, reason=reason
            )
        else:
            logfire.error("hand-back errored {task_id}", task_id=task_id, reason=reason)

    async def _run[TransportT: ClientTransport](
        self, client: Client[TransportT], occurrence: EventOccurrence, task_id: str
    ) -> _HandBack:
        try:
            created = task_created_from(occurrence)
            logfire.info(
                "event received {event_type} {task_id}",
                event_type=TASK_CREATED,
                task_id=task_id,
            )
            instructions = skill_instructions(await client.read_skill(SKILL_URI))
            logfire.info(
                "skill loaded {skill_uri} for {task_id}",
                skill_uri=SKILL_URI,
                task_id=task_id,
            )
            with logfire.span("agent run {task_id}", task_id=task_id):
                run = await self._agent.run(
                    created.description, instructions=instructions
                )
        except TASK_ERRORS as error:
            logfire.exception("task failed {task_id}", task_id=task_id)
            message = str(error) or type(error).__name__
            return FAIL_TASK, fail_task_arguments(task_id, message)
        return COMPLETE_TASK, complete_task_arguments(task_id, run.output)
