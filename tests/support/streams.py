"""Event streams that end or fail at once, standing in for a subscription."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import Final, final, override

from fastmcp import Client
from fastmcp.client.transports import ClientTransport
from fastmcp_events import EventOccurrence, EventSubscription
from mcp import MCPError
from mcp.types import INTERNAL_ERROR, INVALID_REQUEST

from mcp_harness.contract import Subscription, Unconfirmed

OPEN_SUBSCRIPTION: Final = Subscription.open
"""The production `Subscription.open`, kept for fakes while a test patches it."""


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
        self.truncated: bool = False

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


@final
class ErrorResponding[TransportT: ClientTransport](Ending[TransportT]):
    """A stream whose request got an HTTP error status without a JSON-RPC body."""

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in tuple[EventOccurrence, ...]():
            yield occurrence
        raise MCPError(INTERNAL_ERROR, "Server returned an error response")


@final
class Gapped[TransportT: ClientTransport](Ending[TransportT]):
    """A stream that signals a gap and ends at once."""

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in tuple[EventOccurrence, ...]():
            yield occurrence
        self.truncated = True


@final
class Gapping[TransportT: ClientTransport](Ending[TransportT]):
    """A stream that signals a gap, another when `again` is set, and never yields."""

    def __init__(
        self,
        client: Client[TransportT],
        event_type: str,
        *,
        cursor: str | None,
    ) -> None:
        super().__init__(client, event_type, cursor=cursor)
        self.again = asyncio.Event()

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in tuple[EventOccurrence, ...]():
            yield occurrence
        self.truncated = True
        _ = await self.again.wait()
        self.truncated = True
        _ = await asyncio.Event().wait()


@final
class Gated[TransportT: ClientTransport](Ending[TransportT]):
    """A stream the server activates when `gate` is set and closes when `end` is."""

    def __init__(
        self,
        client: Client[TransportT],
        event_type: str,
        *,
        cursor: str | None,
    ) -> None:
        super().__init__(client, event_type, cursor=cursor)
        self.cursor = Unconfirmed(cursor or "")
        self.gate = asyncio.Event()
        self.started = asyncio.Event()
        self.end = asyncio.Event()

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in tuple[EventOccurrence, ...]():
            yield occurrence
        self.started.set()
        _ = await self.gate.wait()
        self.cursor = "active"
        _ = await self.end.wait()


class Tracked[TransportT: ClientTransport]:
    """A real subscription that records when its iteration is closed."""

    def __init__(
        self,
        client: Client[TransportT],
        event_type: str,
        *,
        cursor: str | None,
    ) -> None:
        self._subscription: EventSubscription = OPEN_SUBSCRIPTION(
            client, event_type, cursor=cursor
        )
        self.name: str = event_type
        self.released: bool = False

    @property
    def cursor(self) -> str | None:
        return self._subscription.cursor

    @property
    def truncated(self) -> bool:
        return self._subscription.truncated

    @truncated.setter
    def truncated(self, value: bool) -> None:
        self._subscription.truncated = value

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        try:
            async with aclosing(aiter(self._subscription)) as occurrences:
                async for occurrence in occurrences:
                    yield occurrence
        finally:
            self.released = True


@final
class Interrupted[TransportT: ClientTransport](Tracked[TransportT]):
    """A real subscription, read once `gate` is set, that ends after two events."""

    def __init__(
        self,
        client: Client[TransportT],
        event_type: str,
        *,
        cursor: str | None,
    ) -> None:
        super().__init__(client, event_type, cursor=cursor)
        self.gate = asyncio.Event()

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        _ = await self.gate.wait()
        remaining = 2
        async with aclosing(super().__aiter__()) as occurrences:
            async for occurrence in occurrences:
                yield occurrence
                remaining -= 1
                if not remaining:
                    return
