"""HTTP routes of the client agent."""

from typing import Annotated

from fastapi import APIRouter, HTTPException, status
from pydantic import BaseModel, StringConstraints

from mcp_harness.client_agent.agent import (
    NoTaskCreatedError,
    Submission,
    handle_input,
)
from mcp_harness.client_agent.dependencies import AgentDep

tasks_router = APIRouter(prefix="/tasks", tags=["tasks"])


class NewTask(BaseModel):
    """The text to turn into a task."""

    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


async def create_task(new_task: NewTask, agent: AgentDep) -> Submission:
    """Run the agent once on the text and report the task it created."""
    try:
        return await handle_input(agent, new_task.text)
    except NoTaskCreatedError as error:
        raise HTTPException(status.HTTP_502_BAD_GATEWAY, str(error)) from error


# Registered by call: strict mypy rejects the `Any` in the decorators' types.
tasks_router.add_api_route(
    "", create_task, methods=["POST"], status_code=status.HTTP_201_CREATED
)
