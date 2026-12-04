"""Event streams that end or fail at once, standing in for a subscription."""

from collections.abc import AsyncGenerator
from typing import final, override

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventOccurrence
from mcp import MCPError
from mcp.types import INVALID_REQUEST


class Ending[TransportT: ClientTransport]:
    """A stream that ends at once, as one does when its server closes it."""

    def __init__(
        self,
        _client: Client[TransportT],
        event_type: str,
        *,
        cursor: str | None,
    ) -> None:
        self.name: str = event_type
        self.cursor: str | None = cursor

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in tuple[EventOccurrence, ...]():
            yield occurrence


@final
class Failing[TransportT: ClientTransport](Ending[TransportT]):
    """A stream that fails at once."""

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in tuple[EventOccurrence, ...]():
            yield occurrence
        msg = "stream dropped"
        raise RuntimeError(msg)


@final
class Rejecting[TransportT: ClientTransport](Ending[TransportT]):
    """A stream the server answers with a protocol error."""

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in tuple[EventOccurrence, ...]():
            yield occurrence
        raise MCPError(INVALID_REQUEST, "events/stream rejected")
