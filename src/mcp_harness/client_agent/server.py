"""The uvicorn server that serves the client agent."""

import contextlib
import signal
import socket
from types import FrameType
from typing import final, override

import uvicorn

from mcp_harness.client_agent.completions import Completions


def _already_handled(_signum: int, _frame: FrameType | None) -> None:
    """Take the signal that uvicorn raises again once it has shut down."""


@final
class Server(uvicorn.Server):
    """A uvicorn server that ends the open event streams when it shuts down.

    uvicorn waits for open requests before it tells the app to shut down, and an
    event stream never finishes on its own. Left open, it would be cancelled
    when the graceful timeout expires.
    """

    def __init__(self, config: uvicorn.Config, completions: Completions) -> None:
        """Serve `config`; `completions` holds the app's open event streams."""
        super().__init__(config)
        self.completions = completions

    @override
    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        """End the event streams, then shut down as uvicorn does."""
        self.completions.close()
        await super().shutdown(sockets)

    @override
    def run(self, sockets: list[socket.socket] | None = None) -> None:
        """Serve until stopped, and return even when a signal stopped the server.

        After shutting down, uvicorn raises that signal again. The default
        action for SIGTERM would end the process before the caller could flush
        telemetry; SIGINT would raise `KeyboardInterrupt`.
        """
        previous = signal.signal(signal.SIGTERM, _already_handled)
        try:
            with contextlib.suppress(KeyboardInterrupt):
                super().run(sockets)
        finally:
            _ = signal.signal(signal.SIGTERM, previous)
