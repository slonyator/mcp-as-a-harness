"""HTTP routes of the client agent."""

from collections.abc import AsyncIterable
from typing import Annotated

from fastapi import APIRouter, HTTPException, status
from fastapi.responses import JSONResponse
from fastapi.sse import EventSourceResponse, ServerSentEvent
from fastmcp.exceptions import ToolError
from pydantic import BaseModel, StringConstraints

from mcp_harness.client_agent.agent import (
    NoTaskCreatedError,
    Submission,
    handle_input,
)
from mcp_harness.client_agent.dependencies import (
    AgentDep,
    CompletionsDep,
    TasksDep,
)
from mcp_harness.contract import TASK_COMPLETED, Task

tasks_router = APIRouter(prefix="/tasks", tags=["tasks"])
events_router = APIRouter(prefix="/events", tags=["events"])


class NewTask(BaseModel):
    """The text to turn into a task."""

    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


async def create_task(new_task: NewTask, agent: AgentDep) -> Submission:
    """Run the agent once on the text and report the task it created."""
    try:
        return await handle_input(agent, new_task.text)
    except NoTaskCreatedError as error:
        raise HTTPException(status.HTTP_502_BAD_GATEWAY, str(error)) from error


async def read_task(task_id: str, tasks: TasksDep) -> Task | JSONResponse:
    """Return the task as stored on the MCP server."""
    try:
        return await tasks.get(task_id)
    except ToolError as error:
        # An expected miss is returned: Logfire records whatever a route raises.
        body: dict[str, str] = {"detail": str(error)}
        return JSONResponse(body, status.HTTP_404_NOT_FOUND)


async def stream_completions(
    completions: CompletionsDep,
) -> AsyncIterable[ServerSentEvent]:
    """Stream every task completed while the caller is connected."""
    async for task in completions:
        yield ServerSentEvent(data=task, event=TASK_COMPLETED, id=task.task_id)


# Registered by call: strict mypy rejects the `Any` in the decorators' types.
tasks_router.add_api_route(
    "", create_task, methods=["POST"], status_code=status.HTTP_201_CREATED
)
tasks_router.add_api_route(
    "/{task_id}", read_task, methods=["GET"], response_model=Task
)
events_router.add_api_route(
    "", stream_completions, methods=["GET"], response_class=EventSourceResponse
)
