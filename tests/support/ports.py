"""Loopback ports for servers a test starts."""

import socket
from contextlib import ExitStack
from typing import cast


def free_ports(count: int) -> list[int]:
    """Ask the OS for `count` distinct unused loopback TCP ports."""
    with ExitStack() as held:
        socks = [held.enter_context(socket.socket()) for _ in range(count)]
        for sock in socks:
            sock.bind(("127.0.0.1", 0))
        return [cast("tuple[str, int]", sock.getsockname())[1] for sock in socks]


def free_port() -> int:
    """Ask the OS for an unused loopback TCP port."""
    [port] = free_ports(1)
    return port
