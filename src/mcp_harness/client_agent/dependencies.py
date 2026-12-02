"""Per-application resources, set up by the lifespan and injected into routes."""

from collections.abc import AsyncGenerator
from typing import Annotated, TypedDict

from fastapi import Depends, HTTPException, Request, status
from pydantic_ai import Agent

from mcp_harness.client_agent.agent import CreatedTasks
from mcp_harness.client_agent.listener import ListenerStoppedError
from mcp_harness.client_agent.streams import OpenStreams
from mcp_harness.client_agent.tasks import Tasks
from mcp_harness.contract import Task

type ClientAgent = Agent[CreatedTasks, str]


class AppState(TypedDict):
    """What the lifespan makes available to every request."""

    agent: ClientAgent
    tasks: Tasks
    streams: OpenStreams


class AppRequest(Request[AppState]):
    """A request whose state is typed.

    FastAPI does not recognize `Request[AppState]`, but it injects the request
    into any parameter annotated with a `Request` subclass.
    """


def get_agent(request: AppRequest) -> ClientAgent:
    """Return the agent that the lifespan entered."""
    return request.state["agent"]


def get_tasks(request: AppRequest) -> Tasks:
    """Return task access over the client that the lifespan connected."""
    return request.state["tasks"]


def get_streams(request: AppRequest) -> OpenStreams:
    """Return the registry that ends event streams on shutdown."""
    return request.state["streams"]


async def get_completions(
    tasks: Annotated[Tasks, Depends(get_tasks)],
    streams: Annotated[OpenStreams, Depends(get_streams)],
) -> AsyncGenerator[Task]:
    """Start following completions before the response to the caller starts."""
    try:
        completions = await tasks.completions()
    except ListenerStoppedError as error:
        detail = "Completion listener stopped"
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, detail) from error
    return streams.until_closed(completions)


type AgentDep = Annotated[ClientAgent, Depends(get_agent)]
type TasksDep = Annotated[Tasks, Depends(get_tasks)]
type CompletionsDep = Annotated[AsyncGenerator[Task], Depends(get_completions)]
