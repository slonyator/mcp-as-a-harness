"""The hand-back of a task's outcome to the server."""

from typing import Literal

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from mcp.types import TextContent
from pydantic import BaseModel, JsonValue

from mcp_harness.contract.connection import Session, UnavailableError
from mcp_harness.contract.tasks import (
    REPORT_FAILURE,
    SUBMIT_RESULT,
    Payload,
    Refusal,
    TaskResult,
    Translation,
)


class Delivery(BaseModel):
    """What became of a hand-back, sent once and never retried.

    A refusal is the server saying the task cannot take the hand-back any more,
    an error is any other tool error result, and a loss is a connection that
    failed or an answer that ran out of time. `reason` is the error text, or
    the cause of the loss; it is empty when the hand-back was accepted.
    """

    outcome: Literal["accepted", "refused", "errored", "lost"]
    reason: str = ""

    @staticmethod
    async def complete[TransportT: ClientTransport](
        client: Client[TransportT],
        task_id: str,
        claimant: str,
        result: TaskResult | Translation,
        *,
        seconds: float,
    ) -> Delivery:
        """Hand `result` back for `task_id` as `claimant`, waiting `seconds`.

        Raises:
            MCPError: The server answered with a protocol error that is no loss.
        """
        return await Delivery._send(
            client,
            SUBMIT_RESULT,
            Payload.complete(task_id, result, claimant),
            task_id,
            seconds,
        )

    @staticmethod
    async def fail[TransportT: ClientTransport](
        client: Client[TransportT],
        task_id: str,
        claimant: str,
        message: str,
        *,
        seconds: float,
    ) -> Delivery:
        """Hand a failure with `message` back for `task_id` as `claimant`.

        Raises:
            MCPError: The server answered with a protocol error that is no loss.
        """
        return await Delivery._send(
            client,
            REPORT_FAILURE,
            Payload.fail(task_id, message, claimant),
            task_id,
            seconds,
        )

    @staticmethod
    async def _send[TransportT: ClientTransport](
        client: Client[TransportT],
        tool: str,
        arguments: dict[str, JsonValue],
        task_id: str,
        seconds: float,
    ) -> Delivery:
        """Call `tool` once; the clock of `seconds` starts after the write."""
        try:
            with Session.request(client):
                answer = await client.call_tool(
                    tool, arguments, timeout=seconds, raise_on_error=False
                )
        except UnavailableError as loss:
            return Delivery(outcome="lost", reason=str(loss.__cause__))
        if not answer.is_error:
            return Delivery(outcome="accepted")
        reason = " ".join(
            block.text for block in answer.content if isinstance(block, TextContent)
        )
        if Refusal.recognises(reason, task_id):
            return Delivery(outcome="refused", reason=reason)
        return Delivery(outcome="errored", reason=reason)
