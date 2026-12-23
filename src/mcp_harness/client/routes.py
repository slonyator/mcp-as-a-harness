"""HTTP routes of the client agent."""

from collections.abc import AsyncIterable
from typing import Annotated, ClassVar, final

from fastapi import APIRouter, HTTPException, status
from fastapi.responses import JSONResponse, Response
from fastapi.sse import EventSourceResponse, ServerSentEvent
from pydantic import BaseModel, StringConstraints

from mcp_harness.client.agent import NotStartedError
from mcp_harness.client.dependencies import (
    CoordinatorDep,
    HealthDep,
    StreamDep,
)
from mcp_harness.client.gateway import NotFoundError, Snapshot, StartRefusedError
from mcp_harness.contract import HEALTH_BODY, HEALTH_PATH


class NewTask(BaseModel):
    """The text to turn into a task."""

    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class Receipt(BaseModel):
    """The Task started for one posted text."""

    task_id: str


@final
class Tasks:
    """The task routes: start a task from text, read one and cancel one."""

    router: ClassVar[APIRouter] = APIRouter(prefix="/tasks", tags=["tasks"])

    @staticmethod
    @router.post("", status_code=status.HTTP_201_CREATED)
    async def create(new_task: NewTask, texts: CoordinatorDep) -> Receipt:
        """Have the agent start the Task for the posted text and report its id."""
        try:
            return Receipt(task_id=await texts.start(new_task.text))
        except (StartRefusedError, NotStartedError) as error:
            raise HTTPException(status.HTTP_502_BAD_GATEWAY, str(error)) from error

    @staticmethod
    @router.get("/{task_id}", response_model=Snapshot, response_model_exclude_none=True)
    async def read(task_id: str, texts: CoordinatorDep) -> Snapshot | JSONResponse:
        """Return the status of a posted text, reading its task once.

        An expected miss is returned: Logfire records whatever a route raises.
        """
        try:
            return await texts.read(task_id)
        except NotFoundError as error:
            body: dict[str, str] = {"detail": str(error)}
            return JSONResponse(body, status.HTTP_404_NOT_FOUND)

    @staticmethod
    @router.delete(
        "/{task_id}", status_code=status.HTTP_204_NO_CONTENT, response_model=None
    )
    async def cancel(task_id: str, texts: CoordinatorDep) -> Response:
        """Cancel a task this service started, once.

        An expected miss is returned: Logfire records whatever a route raises.
        """
        try:
            await texts.cancel(task_id)
        except NotFoundError as error:
            body: dict[str, str] = {"detail": str(error)}
            return JSONResponse(body, status.HTTP_404_NOT_FOUND)
        return Response(status_code=status.HTTP_204_NO_CONTENT)


@final
class Events:
    """The event routes: stream task outcomes as Server-Sent Events."""

    router: ClassVar[APIRouter] = APIRouter(prefix="/events", tags=["events"])

    @staticmethod
    @router.get("", response_class=EventSourceResponse)
    async def stream(completions: StreamDep) -> AsyncIterable[ServerSentEvent]:
        """Stream every task outcome published while the caller is connected."""
        async for snapshot in completions:
            yield ServerSentEvent(
                data=snapshot.model_dump(exclude_none=True),
                event=f"task.{snapshot.status}",
                id=snapshot.task_id,
            )


@final
class Health:
    """The health route: report whether the MCP server answers its health probe."""

    router: ClassVar[APIRouter] = APIRouter(tags=["health"])

    @staticmethod
    @router.get(HEALTH_PATH, response_model=None)
    async def check(_healthy: HealthDep) -> Response:
        """Answer with the health body once the MCP server probes as healthy."""
        return Response(HEALTH_BODY, media_type="application/json")
