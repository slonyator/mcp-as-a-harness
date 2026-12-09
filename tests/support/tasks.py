"""Helpers that run process_task as an MCP Task and read how it ended."""

import asyncio
from typing import ClassVar

from fastmcp.client.client import CallToolResult
from fastmcp_tasks.client import ToolTask, call_tool_task
from fastmcp_tasks.client_models import ClientGetTaskResult
from pydantic import BaseModel, ConfigDict, Field

from mcp_harness.contract import (
    COMPLETE_TASK,
    FAIL_TASK,
    PROCESS_TASK,
    TaskResult,
    complete_task_arguments,
    fail_task_arguments,
    process_task_arguments,
)
from tests.conftest import EVENT_TIMEOUT, InMemoryClient

RESULT = TaskResult(summary="One sentence.", keywords=["a", "b", "c"])
TEXT = "Some text."


class Block(BaseModel):
    text: str


class Outcome(BaseModel):
    """The tool result a finished Task carries."""

    model_config: ClassVar[ConfigDict] = ConfigDict(populate_by_name=True)

    content: list[Block]
    is_error: bool = Field(default=False, alias="isError")
    structured_content: TaskResult | None = Field(
        default=None, alias="structuredContent"
    )

    @property
    def text(self) -> str:
        """The text of the sole content block."""
        [block] = self.content
        return block.text


class _Finished(BaseModel):
    result: Outcome


async def start_task(client: InMemoryClient, description: str = TEXT) -> ToolTask:
    """Start process_task as an MCP Task and return its handle."""
    return await call_tool_task(
        client, PROCESS_TASK, process_task_arguments(description)
    )


async def hand_back(
    client: InMemoryClient, task_id: str, result: TaskResult = RESULT
) -> CallToolResult:
    """Call complete_task, returning a tool error result instead of raising."""
    return await client.call_tool(
        COMPLETE_TASK, complete_task_arguments(task_id, result), raise_on_error=False
    )


async def hand_back_failure(
    client: InMemoryClient, task_id: str, message: str
) -> CallToolResult:
    """Call fail_task, returning a tool error result instead of raising."""
    return await client.call_tool(
        FAIL_TASK, fail_task_arguments(task_id, message), raise_on_error=False
    )


async def ended(task: ToolTask) -> ClientGetTaskResult:
    """Wait until the Task reaches a terminal status."""
    async with asyncio.timeout(EVENT_TIMEOUT):
        return await task.wait()


def outcome_of(final: ClientGetTaskResult) -> Outcome:
    """Read the tool result a completed Task carries."""
    raw = final.model_dump_json(include={"result"})
    return _Finished.model_validate_json(raw).result
