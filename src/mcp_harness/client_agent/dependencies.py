"""Per-application resources, set up by the lifespan and injected into routes."""

from collections.abc import AsyncGenerator
from typing import Annotated, TypedDict

from fastapi import Depends, Request
from pydantic_ai import Agent

from mcp_harness.client_agent.agent import CreatedTasks
from mcp_harness.client_agent.completion_source import CompletionSource
from mcp_harness.client_agent.completions import Completions
from mcp_harness.contract import Task

type ClientAgent = Agent[CreatedTasks, str]


class AppState(TypedDict):
    """What the lifespan makes available to every request."""

    agent: ClientAgent
    source: CompletionSource
    completions: Completions


class AppRequest(Request[AppState]):
    """A request whose state is typed.

    FastAPI does not recognize `Request[AppState]`, but it injects the request
    into any parameter annotated with a `Request` subclass.
    """


def get_agent(request: AppRequest) -> ClientAgent:
    """Return the agent that the lifespan entered."""
    return request.state["agent"]


def get_source(request: AppRequest) -> CompletionSource:
    """Return the source of completion answers over the connected client."""
    return request.state["source"]


def get_completions(request: AppRequest) -> Completions:
    """Return the completions the lifespan runs."""
    return request.state["completions"]


async def open_stream(
    completions: Annotated[Completions, Depends(get_completions)],
) -> AsyncGenerator[Task]:
    """Start following completions before the response to the caller starts."""
    return await completions.open()


type AgentDep = Annotated[ClientAgent, Depends(get_agent)]
type SourceDep = Annotated[CompletionSource, Depends(get_source)]
type StreamDep = Annotated[AsyncGenerator[Task], Depends(open_stream)]
