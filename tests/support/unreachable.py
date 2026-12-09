"""MCP servers whose sessions never open, or whose requests are never answered."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Final

from fastmcp import FastMCP
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

DOWN: Final = "down"
STALL: Final = "stall"


@asynccontextmanager
async def refuse(server: FastMCP[None]) -> AsyncGenerator[None]:
    if server.name == DOWN:
        msg = "server down"
        raise OSError(msg)
    yield


def down_server() -> FastMCP[None]:
    """A server that refuses every session."""
    return FastMCP(DOWN, lifespan=refuse)


async def stall() -> str:
    """Never return."""
    _ = await asyncio.Event().wait()
    return "unreachable"


def stalling_app() -> Starlette:
    """A server whose one tool, `stall`, never returns."""
    server: FastMCP[None] = FastMCP("stalling")
    _ = server.tool(stall)
    return server.http_app(path="/mcp")


async def never_answer(_request: Request) -> Response:
    """Accept the request and never answer it."""
    _ = await asyncio.Event().wait()
    return Response()


def silent_app() -> Starlette:
    """A server that accepts every request on `/mcp` and never answers."""
    return Starlette(routes=[Route("/mcp", never_answer, methods=["GET", "POST"])])
