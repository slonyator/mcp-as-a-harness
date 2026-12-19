"""Event streams that end or fail at once, standing in for a subscription."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing, suppress
from typing import Final, final, override

import pytest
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


@final
class Relayed[TransportT: ClientTransport](Tracked[TransportT]):
    """A real subscription whose delivery a test controls, passing through by default.

    `start` holds the subscription until set, `release` holds each occurrence
    after activation until set, `repeat` yields an occurrence a second time,
    `end` closes the stream as a server close does and `fail` raises a protocol
    error. `delivered` waits until the reader asked for more after an
    occurrence.
    """

    def __init__(
        self,
        client: Client[TransportT],
        event_type: str,
        *,
        cursor: str | None,
    ) -> None:
        super().__init__(client, event_type, cursor=cursor)
        self.opened_from: str | None = cursor
        self.start = asyncio.Event()
        self.start.set()
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()
        self.holding = asyncio.Event()
        self.repeat: set[str] = set()
        self._failure: MCPError | None = None
        self._stopped = asyncio.Event()
        self._woken = asyncio.Event()
        self._ended = False
        self._yielded: dict[str, int] = {}
        self._changed = asyncio.Event()

    def end(self) -> None:
        """End the stream after activation, as a server close does."""
        self._ended = True
        self._stopped.set()
        self._woken.set()

    def fail(self, error: MCPError) -> None:
        """Raise `error` from the stream."""
        self._failure = error
        self._stopped.set()
        self._woken.set()

    async def delivered(self, event_id: str, seconds: float, times: int = 1) -> None:
        """Wait until the reader asked for more after the `times`-th yield of the id."""
        async with asyncio.timeout(seconds):
            while self._yielded.get(event_id, 0) < times:
                self._changed.clear()
                _ = await self._changed.wait()

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        self.started.set()
        _ = await self.start.wait()
        async with aclosing(super().__aiter__()) as occurrences:
            while True:
                occurrence = await self._next(occurrences)
                if occurrence is None:
                    return
                if not self.release.is_set():
                    self.holding.set()
                    _ = await self.release.wait()
                copies = 2 if occurrence.event_id in self.repeat else 1
                for _copy in range(copies):
                    yield occurrence
                    self._yielded[occurrence.event_id] = (
                        self._yielded.get(occurrence.event_id, 0) + 1
                    )
                    self._changed.set()

    async def _next(
        self, occurrences: AsyncGenerator[EventOccurrence]
    ) -> EventOccurrence | None:
        if not self._stopped.is_set():
            self._woken.clear()
        getting = asyncio.create_task(anext(occurrences, None))
        getting.add_done_callback(lambda _done: self._woken.set())
        try:
            _ = await self._woken.wait()
        finally:
            if not getting.done():
                _ = getting.cancel()
                with suppress(asyncio.CancelledError):
                    await getting
        if self._failure is not None:
            raise self._failure
        if not getting.done() or getting.cancelled() or self._ended:
            return None
        return getting.result()


def relaying[TransportT: ClientTransport](
    monkeypatch: pytest.MonkeyPatch, *event_types: str
) -> list[Relayed[TransportT]]:
    """Open `event_types` subscriptions as `Relayed`; the list fills as they open."""
    relays: list[Relayed[TransportT]] = []

    def opener(
        client: Client[TransportT], name: str, *, cursor: str | None
    ) -> EventSubscription | Relayed[TransportT]:
        if name not in event_types:
            return OPEN_SUBSCRIPTION(client, name, cursor=cursor)
        relays.append(Relayed(client, name, cursor=cursor))
        return relays[-1]

    monkeypatch.setattr(Subscription, "open", opener)
    return relays
