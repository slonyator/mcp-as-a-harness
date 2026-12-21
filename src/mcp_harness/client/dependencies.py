"""Per-application resources, set up by the lifespan and injected into routes."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Annotated, Final, TypedDict

from fastapi import Depends, Request

from mcp_harness.client.broadcast import Waits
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
    waits: Waits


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
        """Return the coordinator of the posted texts."""
        return request.state["coordinator"]

    @staticmethod
    def waits(request: StateRequest) -> Waits:
        """Return the waits the lifespan runs."""
        return request.state["waits"]

    @staticmethod
    def stream(
        waits: Annotated[Waits, Depends(waits)],
    ) -> AsyncGenerator[Snapshot]:
        """Open the stream before the response to the caller starts."""
        return waits.open()


type HealthDep = Annotated[None, Depends(Provider.health)]
type CoordinatorDep = Annotated[Coordinator, Depends(Provider.coordinator)]
type WaitsDep = Annotated[Waits, Depends(Provider.waits)]
type StreamDep = Annotated[AsyncGenerator[Snapshot], Depends(Provider.stream)]
