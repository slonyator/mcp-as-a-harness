"""Shared fakes for the event-agent tests."""

import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import final

from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventOccurrence, EventsClientExtension
from fastmcp_tasks.client import ToolTask
from pydantic import JsonValue, TypeAdapter
from pydantic_ai.messages import (
    ModelMessage,
    ModelResponse,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.contract import TASK_CREATED, TaskResult
from mcp_harness.server_agent.tasks import Agent
from tests.conftest import EVENT_TIMEOUT, InMemoryClient, listen
from tests.support.tasks import start_task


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
        self,
        result: TaskResult = RESULT,
        *,
        fail_on: str | None = None,
        error: Exception | None = None,
    ) -> None:
        """Answer with `result`; raise `error` for the prompt `fail_on`.

        The default error is a `RuntimeError("model unavailable")`.
        """
        self.result = result
        self.fail_on = fail_on
        self.error = error or RuntimeError("model unavailable")
        self.instructions: list[str | None] = []
        self.prompts: list[str] = []

    def __call__(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        """Record the request and call the output tool with the result."""
        self.instructions.append(info.instructions)
        prompts = user_prompts(messages)
        self.prompts.extend(prompts)
        if self.fail_on in prompts:
            raise self.error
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
) -> list[tuple[EventOccurrence, ToolTask]]:
    """Start MCP Tasks in order; return each task.created occurrence and handle."""
    received = await listen(client, TASK_CREATED, count=len(descriptions))
    tasks = [await start_task(client, description) for description in descriptions]
    occurrences = await asyncio.wait_for(received, EVENT_TIMEOUT)
    return list(zip(occurrences, tasks, strict=True))
