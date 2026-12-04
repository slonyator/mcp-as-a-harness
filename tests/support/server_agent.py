"""Shared fakes for the event-agent tests."""

import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import final

from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventOccurrence, EventsClientExtension
from pydantic import JsonValue, TypeAdapter
from pydantic_ai.messages import (
    ModelMessage,
    ModelResponse,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.contract import (
    CREATE_TASK,
    TASK_CREATED,
    TaskResult,
    create_task_arguments,
)
from mcp_harness.server_agent.tasks import Agent
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, listen


@asynccontextmanager
async def connect_agent(server: FastMCP[None]) -> AsyncGenerator[InMemoryClient]:
    """Connect like the event agent does: with the Events and Skills extensions."""
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    session = Client(FastMCPTransport(server), extensions=extensions)
    async with session:
        yield session


RESULT = TaskResult(summary="A short summary.", keywords=["alpha", "beta", "gamma"])

RESPONSE = TypeAdapter(ModelResponse)


@final
class RecordingModel:
    """A FunctionModel body that records each request and returns a result."""

    def __init__(
        self, result: TaskResult = RESULT, *, fail_on: str | None = None
    ) -> None:
        """Answer with `result`; raise for the prompt `fail_on`."""
        self.result = result
        self.fail_on = fail_on
        self.instructions: list[str | None] = []
        self.prompts: list[str] = []

    def __call__(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        """Record the request and call the output tool with the result."""
        self.instructions.append(info.instructions)
        prompts = user_prompts(messages)
        self.prompts.extend(prompts)
        if self.fail_on in prompts:
            msg = "model unavailable"
            raise RuntimeError(msg)
        part: dict[str, JsonValue] = {
            "part_kind": "tool-call",
            "tool_name": info.output_tools[0].name,
            "args": self.result.model_dump_json(),
        }
        parts: list[JsonValue] = [part]
        response: dict[str, JsonValue] = {"parts": parts}
        return RESPONSE.validate_python(response)

    def agent(self) -> Agent:
        """An agent whose model is this recorder."""
        return Agent(FunctionModel(self))


def user_prompts(messages: Sequence[ModelMessage]) -> list[str]:
    return [
        part.content
        for message in messages
        if message.kind == "request"
        for part in message.parts
        if part.part_kind == "user-prompt" and isinstance(part.content, str)
    ]


async def created_occurrences(
    client: InMemoryClient, descriptions: Sequence[str]
) -> list[EventOccurrence]:
    """Create tasks and return their task.created occurrences in order."""
    received = await listen(client, TASK_CREATED, count=len(descriptions))
    for description in descriptions:
        _ = await client.call_tool(CREATE_TASK, create_task_arguments(description))
    return await asyncio.wait_for(received, EVENT_TIMEOUT)


@final
class FakeStream:
    """An event subscription that yields given occurrences, then ends or raises."""

    def __init__(
        self,
        occurrences: Sequence[EventOccurrence] = (),
        *,
        cursor: str | None = None,
        end_cursor: str = "c-end",
        error: Exception | None = None,
        block: bool = False,
    ) -> None:
        """Start at `cursor`; move to `end_cursor` after the last occurrence."""
        self.cursor = cursor
        self._occurrences = occurrences
        self._end_cursor = end_cursor
        self._error = error
        self._block = block

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        """Activate, yield each occurrence, then end, raise or block.

        Yields once first, like a real stream waiting for its active frame, so
        the listener's readiness watcher sees an inactive stream.
        """
        await asyncio.sleep(0)
        self.cursor = self.cursor or "c-active"
        for occurrence in self._occurrences:
            yield occurrence
        self.cursor = self._end_cursor
        if self._error is not None:
            raise self._error
        if self._block:
            _ = await asyncio.Event().wait()


class OpenedEnoughError(Exception):
    """The fake opener has no more streams."""


@final
class FakeOpener:
    """Hands out prepared streams and records each cursor it is given."""

    def __init__(self, streams: Sequence[FakeStream]) -> None:
        """Return `streams` in order, then raise OpenedEnoughError."""
        self.cursors: list[str | None] = []
        self._streams = list(streams)

    def __call__(
        self, _client: InMemoryClient, _event_type: str, *, cursor: str | None = None
    ) -> FakeStream:
        """Record `cursor` and return the next stream."""
        self.cursors.append(cursor)
        if not self._streams:
            raise OpenedEnoughError
        return self._streams.pop(0)
