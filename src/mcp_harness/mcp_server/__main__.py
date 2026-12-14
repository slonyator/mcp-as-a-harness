"""Serve the MCP server over Streamable HTTP."""

import asyncio
import os
from collections.abc import Mapping
from typing import Final, cast

from starlette.middleware import Middleware
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from mcp_harness import telemetry
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.server import (
    DEFAULT_RESULT_TIMEOUT_SECONDS,
    EXECUTION_TTL,
)

PORT = 8000
PATH = "/mcp"
DEFAULT_HOST = "127.0.0.1"
RESULT_TIMEOUT_ENV: Final = "MCP_HARNESS_RESULT_TIMEOUT_SECONDS"
EXPECTED_OUTCOMES: Final = (
    *(
        telemetry.Outcome(method=method, code="-32602", message=r"Task .+ not found")
        for method in ("tasks/get", "tasks/cancel")
    ),
)
"""A status read or a cancel of an unknown Task is the client's miss."""


def read_result_timeout(environ: Mapping[str, str]) -> float:
    """Read the result bound; a blank value means the default."""
    raw = environ.get(RESULT_TIMEOUT_ENV, "")
    if not raw.strip():
        return DEFAULT_RESULT_TIMEOUT_SECONDS
    limit = EXECUTION_TTL.total_seconds()
    try:
        value = float(raw)
    except ValueError:
        value = float("nan")
    if not 0 < value < limit:
        msg = (
            f"{RESULT_TIMEOUT_ENV} must be a positive number below {limit:g} "
            f"seconds, got {raw!r}"
        )
        raise SystemExit(msg)
    return value


def _drain_on_lifespan(app: ASGIApp, service: telemetry.Service) -> ASGIApp:
    """Drain after transport shutdown, before Uvicorn replays its signal."""

    async def wrapped(scope: Scope, receive: Receive, send: Send) -> None:
        if cast("str", scope["type"]) != "lifespan":
            await app(scope, receive, send)
            return

        async def send_after_drain(message: Message) -> None:
            if cast("str", message["type"]) in (
                "lifespan.shutdown.complete",
                "lifespan.shutdown.failed",
            ):
                await asyncio.to_thread(service.flush)
            await send(message)

        await app(scope, receive, send_after_drain)

    return wrapped


def main() -> None:
    """Configure telemetry, then serve Streamable HTTP until stopped."""
    service = telemetry.Service("mcp-server", distributed_tracing=True)
    service.configure()
    host = os.environ.get("MCP_HARNESS_HOST", DEFAULT_HOST)
    server = create_server(result_timeout_seconds=read_result_timeout(os.environ))
    middleware = [Middleware(_drain_on_lifespan, service=service)]
    with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
        server.run(
            transport="http",
            host=host,
            port=PORT,
            path=PATH,
            middleware=middleware,
        )


if __name__ == "__main__":
    main()
