"""Per-application resources, set up by the lifespan and injected into routes."""

from collections.abc import AsyncGenerator
from typing import Annotated, TypedDict

from fastapi import Depends, Request

from mcp_harness.client.broadcast import Listener
from mcp_harness.client.gateway import TaskServer
from mcp_harness.client.tasks import Agent
from mcp_harness.contract import Task


class State(TypedDict):
    """What the lifespan makes available to every request."""

    agent: Agent
    server: TaskServer
    listener: Listener


class StateRequest(Request[State]):
    """A request whose state is typed.

    FastAPI does not recognize `Request[State]`, but it injects the request
    into any parameter annotated with a `Request` subclass.
    """


class Provider:
    """The dependencies that routes declare, each read from the request state."""

    @staticmethod
    def agent(request: StateRequest) -> Agent:
        """Return the agent that the lifespan entered."""
        return request.state["agent"]

    @staticmethod
    def task_server(request: StateRequest) -> TaskServer:
        """Return the task server over the connected client."""
        return request.state["server"]

    @staticmethod
    def listener(request: StateRequest) -> Listener:
        """Return the listener the lifespan runs."""
        return request.state["listener"]

    @staticmethod
    async def stream(
        listener: Annotated[Listener, Depends(listener)],
    ) -> AsyncGenerator[Task]:
        """Start following completions before the response to the caller starts."""
        return await listener.open()


type AgentDep = Annotated[Agent, Depends(Provider.agent)]
type TaskServerDep = Annotated[TaskServer, Depends(Provider.task_server)]
type StreamDep = Annotated[AsyncGenerator[Task], Depends(Provider.stream)]
