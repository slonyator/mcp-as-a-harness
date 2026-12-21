"""Fan every published outcome out to the open event streams."""

import asyncio
from collections.abc import AsyncGenerator
from typing import final

from mcp_harness.client.gateway import Snapshot


@final
class Subscribers:
    """The open streams that subscribe to the published outcomes.

    A stream gets only what is published while it is open. Closing ends every
    open stream and any stream opened afterwards.
    """

    def __init__(self) -> None:
        """Hold no stream yet."""
        self._subscribers: set[asyncio.Queue[Snapshot | None]] = set()
        self._closed = False

    def open(self) -> AsyncGenerator[Snapshot]:
        """Return a stream of every outcome published from now on."""
        queue = asyncio.Queue[Snapshot | None]()
        if self._closed:
            queue.put_nowait(None)
        self._subscribers.add(queue)
        return self._stream(queue)

    def publish(self, snapshot: Snapshot) -> None:
        """Send `snapshot` to every open stream."""
        for queue in self._subscribers:
            queue.put_nowait(snapshot)

    def close(self) -> None:
        """End every open stream, and any stream opened from now on."""
        self._closed = True
        for queue in self._subscribers:
            queue.put_nowait(None)

    async def _stream(
        self, queue: asyncio.Queue[Snapshot | None]
    ) -> AsyncGenerator[Snapshot]:
        try:
            while (snapshot := await queue.get()) is not None:
                yield snapshot
        finally:
            self._subscribers.discard(queue)
