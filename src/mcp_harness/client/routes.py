"""HTTP routes of the client agent."""

from collections.abc import AsyncIterable
from typing import Annotated, ClassVar, final

from fastapi import APIRouter, HTTPException, status
from fastapi.responses import JSONResponse, Response
from fastapi.sse import EventSourceResponse, ServerSentEvent
from pydantic import BaseModel, StringConstraints

from mcp_harness.client.dependencies import (
    HealthDep,
    LauncherDep,
    StreamDep,
    TaskServerDep,
    WaitsDep,
)
from mcp_harness.client.gateway import NotFoundError, Snapshot
from mcp_harness.client.tasks import NoTaskCreatedError, Receipt
from mcp_harness.contract import HEALTH_BODY, HEALTH_PATH


class NewTask(BaseModel):
    """The text to turn into a task."""

    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


@final
class Tasks:
    """The task routes: start a task from text, read one and cancel one."""

    router: ClassVar[APIRouter] = APIRouter(prefix="/tasks", tags=["tasks"])

    @staticmethod
    @router.post("", status_code=status.HTTP_201_CREATED)
    async def create(
        new_task: NewTask, launcher: LauncherDep, waits: WaitsDep
    ) -> Receipt:
        """Run the launcher once on the text and report the task it started."""
        try:
            return await launcher.create(new_task.text, waits.start)
        except NoTaskCreatedError as error:
            raise HTTPException(status.HTTP_502_BAD_GATEWAY, str(error)) from error

    @staticmethod
    @router.get("/{task_id}", response_model=Snapshot, response_model_exclude_none=True)
    async def read(task_id: str, server: TaskServerDep) -> Snapshot | JSONResponse:
        """Return the status of a task this service started, read once.

        An expected miss is returned: Logfire records whatever a route raises.
        """
        try:
            return await server.read(task_id)
        except NotFoundError as error:
            body: dict[str, str] = {"detail": str(error)}
            return JSONResponse(body, status.HTTP_404_NOT_FOUND)

    @staticmethod
    @router.delete(
        "/{task_id}", status_code=status.HTTP_204_NO_CONTENT, response_model=None
    )
    async def cancel(task_id: str, server: TaskServerDep) -> Response:
        """Cancel a task this service started, once.

        An expected miss is returned: Logfire records whatever a route raises.
        """
        try:
            await server.cancel(task_id)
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
