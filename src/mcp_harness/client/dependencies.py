"""Per-application resources, set up by the lifespan and injected into routes."""

from collections.abc import AsyncGenerator
from typing import Annotated, Final, TypedDict

from fastapi import Depends, Request

from mcp_harness.client.broadcast import Waits
from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.gateway import Snapshot
from mcp_harness.client.tasks import Launcher, Source
from mcp_harness.contract import Probe, UnavailableError

PROBE_TIMEOUT_SECONDS: Final = 2
"""The deadline of one health probe, shorter than that of an MCP call."""


class State(TypedDict):
    """What the lifespan makes available to every request."""

    launcher: Launcher
    coordinator: Coordinator
    url: Source
    waits: Waits


class StateRequest(Request[State]):
    """A request whose state is typed.

    FastAPI does not recognize `Request[State]`, but it injects the request
    into any parameter annotated with a `Request` subclass.
    """


class Provider:
    """The dependencies that routes declare, each read from the request state."""

    @staticmethod
    def launcher(request: StateRequest) -> Launcher:
        """Return the launcher that the lifespan built."""
        return request.state["launcher"]

    @staticmethod
    def address(request: StateRequest) -> str:
        """Return the URL of the MCP server, which only an HTTP server has."""
        url = request.state["url"]
        if not isinstance(url, str):
            raise UnavailableError
        return url

    @staticmethod
    async def health(address: Annotated[str, Depends(address)]) -> None:
        """Probe the MCP server once; an unhealthy server is unavailable."""
        await Probe.check(address, PROBE_TIMEOUT_SECONDS)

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


type LauncherDep = Annotated[Launcher, Depends(Provider.launcher)]
type HealthDep = Annotated[None, Depends(Provider.health)]
type CoordinatorDep = Annotated[Coordinator, Depends(Provider.coordinator)]
type WaitsDep = Annotated[Waits, Depends(Provider.waits)]
type StreamDep = Annotated[AsyncGenerator[Snapshot], Depends(Provider.stream)]
