"""Loopback ports for servers a test starts."""

import socket
from typing import cast


def free_port() -> int:
    """Ask the OS for an unused loopback TCP port."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        _, port = cast("tuple[str, int]", sock.getsockname())
    return port
