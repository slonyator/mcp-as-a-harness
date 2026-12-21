"""Per-application resources, set up by the lifespan and injected into routes."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Annotated, Final, TypedDict

from fastapi import Depends, Request

from mcp_harness.client.broadcast import Streams
from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.gateway import Snapshot

PROBE_TIMEOUT_SECONDS: Final = 2
"""The deadline of one health probe, shorter than that of an MCP call."""


type HealthCheck = Callable[[], Awaitable[None]]
"""Returns when the MCP server is healthy; raises `UnavailableError` if not."""


class State(TypedDict):
    """What the lifespan makes available to every request."""

    coordinator: Coordinator
    health: HealthCheck
    streams: Streams


class StateRequest(Request[State]):
    """A request whose state is typed.

    FastAPI does not recognize `Request[State]`, but it injects the request
    into any parameter annotated with a `Request` subclass.
    """


class Provider:
    """The dependencies that routes declare, each read from the request state."""

    @staticmethod
    async def health(request: StateRequest) -> None:
        """Probe the MCP server once; an unhealthy server is unavailable."""
        await request.state["health"]()

    @staticmethod
    def coordinator(request: StateRequest) -> Coordinator:
        """Return the coordinator that starts, reads and cancels posted texts."""
        return request.state["coordinator"]

    @staticmethod
    def streams(request: StateRequest) -> Streams:
        """Return the streams the outcomes are published to."""
        return request.state["streams"]

    @staticmethod
    def stream(
        streams: Annotated[Streams, Depends(streams)],
    ) -> AsyncGenerator[Snapshot]:
        """Open the stream before the response to the caller starts."""
        return streams.open()


type HealthDep = Annotated[None, Depends(Provider.health)]
type CoordinatorDep = Annotated[Coordinator, Depends(Provider.coordinator)]
type StreamDep = Annotated[AsyncGenerator[Snapshot], Depends(Provider.stream)]
