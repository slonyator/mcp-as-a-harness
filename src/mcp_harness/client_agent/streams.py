"""End the open event streams when the application shuts down."""

from collections.abc import AsyncGenerator
from contextlib import aclosing

import anyio


class OpenStreams:
    """The event streams that are open until the server shuts down."""

    def __init__(self) -> None:
        """Start with no open stream."""
        self._closed: bool = False
        self._waiting: set[anyio.CancelScope] = set()

    def close(self) -> None:
        """End every open stream, and any stream opened from now on."""
        self._closed = True
        for scope in self._waiting:
            scope.cancel()

    async def until_closed[T](self, items: AsyncGenerator[T]) -> AsyncGenerator[T]:
        """Yield from `items` until they end or the streams are closed."""
        async with aclosing(items):
            while not self._closed and (item := await self._next(items)) is not None:
                yield item

    async def _next[T](self, items: AsyncGenerator[T]) -> T | None:
        """The next item, or None; the scope covers one wait and no `yield`.

        So the same task enters and leaves it.
        """
        with anyio.CancelScope() as scope:
            self._waiting.add(scope)
            try:
                return await anext(items, None)
            finally:
                self._waiting.remove(scope)
        return None
