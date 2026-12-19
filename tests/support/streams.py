"""Event streams that end or fail at once, standing in for a subscription."""

import asyncio
from collections import Counter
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

HOLD_SECONDS: Final = 5.0
"""How long a held stream waits for its release before the test fails."""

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
    """A real subscription that a test can hold, repeat, end or fail.

    Everything passes through until a control is used. `start` holds the
    subscribing until it is set (`started` is set once the iteration waits on
    it). `release` holds each occurrence after activation (`holding` is set when
    one waits). `repeat` yields the occurrence of an id twice. `end` ends the
    stream and `fail` raises an error from it. `delivered` waits until the
    reader asked for the occurrence after an id's yield.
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
        self._arrivals = asyncio.Queue[EventOccurrence | None]()
        self._error: Exception | None = None
        self._repeated: str | None = None
        self._resumed: Counter[str] = Counter()
        self._progress = asyncio.Event()

    def repeat(self, event_id: str) -> None:
        """Yield the occurrence of `event_id` twice."""
        self._repeated = event_id

    def end(self) -> None:
        """End the stream, as a server close does."""
        self._arrivals.put_nowait(None)

    def fail(self, error: Exception) -> None:
        """Raise `error` from the stream."""
        self._error = error
        self._arrivals.put_nowait(None)

    async def delivered(self, event_id: str, times: int = 1) -> None:
        """Wait until the reader asked for the next occurrence after `times` yields."""
        async with asyncio.timeout(HOLD_SECONDS):
            while self._resumed[event_id] < times:
                self._progress.clear()
                _ = await self._progress.wait()

    async def _pump(self) -> None:
        async with aclosing(super().__aiter__()) as occurrences:
            async for occurrence in occurrences:
                await self._arrivals.put(occurrence)
        await self._arrivals.put(None)

    @override
    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        if not self.start.is_set():
            self.started.set()
            async with asyncio.timeout(HOLD_SECONDS):
                _ = await self.start.wait()
        pumping = asyncio.create_task(self._pump())
        try:
            while (occurrence := await self._arrivals.get()) is not None:
                for _copy in range(await self._copies(occurrence)):
                    yield occurrence
                    self._resumed[occurrence.event_id] += 1
                    self._progress.set()
        finally:
            _ = pumping.cancel()
            with suppress(asyncio.CancelledError):
                await pumping
            self.released = True
        if self._error is not None:
            raise self._error

    async def _copies(self, occurrence: EventOccurrence) -> int:
        if not self.release.is_set():
            self.holding.set()
            async with asyncio.timeout(HOLD_SECONDS):
                _ = await self.release.wait()
        return 2 if occurrence.event_id == self._repeated else 1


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
