"""HTTP routes of the client agent."""

from fastapi import APIRouter, status
from pydantic import BaseModel

from mcp_harness.client_agent.agent import Submission, handle_input
from mcp_harness.client_agent.dependencies import AgentDep

tasks_router = APIRouter(prefix="/tasks", tags=["tasks"])


class NewTask(BaseModel):
    """The text to turn into a task."""

    text: str


async def create_task(new_task: NewTask, agent: AgentDep) -> Submission:
    """Run the agent once on the text and report the task it created."""
    return await handle_input(agent, new_task.text)


# Registered by call: strict mypy rejects the `Any` in the decorators' types.
tasks_router.add_api_route(
    "", create_task, methods=["POST"], status_code=status.HTTP_201_CREATED
)
