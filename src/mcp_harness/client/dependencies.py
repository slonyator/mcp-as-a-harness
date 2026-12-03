"""Per-application resources, set up by the lifespan and injected into routes."""

from collections.abc import AsyncGenerator
from typing import Annotated, TypedDict

from fastapi import Depends, Request

from mcp_harness.client.broadcast import Listener
from mcp_harness.client.gateway import TaskServer
from mcp_harness.client.tasks import Agent
from mcp_harness.contract import Task


class AppState(TypedDict):
    """What the lifespan makes available to every request."""

    agent: Agent
    server: TaskServer
    listener: Listener


class AppRequest(Request[AppState]):
    """A request whose state is typed.

    FastAPI does not recognize `Request[AppState]`, but it injects the request
    into any parameter annotated with a `Request` subclass.
    """


def get_agent(request: AppRequest) -> Agent:
    """Return the agent that the lifespan entered."""
    return request.state["agent"]


def get_source(request: AppRequest) -> TaskServer:
    """Return the source of completion answers over the connected client."""
    return request.state["server"]


def get_completions(request: AppRequest) -> Listener:
    """Return the completions the lifespan runs."""
    return request.state["listener"]


async def open_stream(
    listener: Annotated[Listener, Depends(get_completions)],
) -> AsyncGenerator[Task]:
    """Start following completions before the response to the caller starts."""
    return await listener.open()


type AgentDep = Annotated[Agent, Depends(get_agent)]
type SourceDep = Annotated[TaskServer, Depends(get_source)]
type StreamDep = Annotated[AsyncGenerator[Task], Depends(open_stream)]
