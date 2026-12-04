"""An MCP server whose sessions never open."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

from fastmcp import FastMCP

DOWN: Final = "down"


@asynccontextmanager
async def refuse(server: FastMCP[None]) -> AsyncGenerator[None]:
    if server.name == DOWN:
        msg = "server down"
        raise OSError(msg)
    yield


def down_server() -> FastMCP[None]:
    """A server that refuses every session."""
    return FastMCP(DOWN, lifespan=refuse)
