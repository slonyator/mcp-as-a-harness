"""Serve the MCP server over Streamable HTTP."""

import asyncio
import os
from typing import Final, cast, final

import logfire
from starlette.middleware import Middleware
from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from mcp_harness import telemetry
from mcp_harness.contract import HEALTH_BODY, HEALTH_PATH
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server.settings import Settings

PORT = 8000
PATH = "/mcp"
EXPECTED_OUTCOMES: Final = (
    *(
        telemetry.Outcome(method=method, code="-32602", message=r"Task .+ not found")
        for method in ("tasks/get", "tasks/cancel")
    ),
)
"""A status read or a cancel of an unknown Task is the client's miss."""


@final
class _DrainOnLifespan:
    """Drain after transport shutdown, before Uvicorn replays its signal."""

    def __init__(self, app: ASGIApp, service: telemetry.Service) -> None:
        """Wrap the app and the service whose telemetry is drained."""
        self._app = app
        self._service = service

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Forward the call, flushing before a shutdown acknowledgment."""
        if cast("str", scope["type"]) != "lifespan":
            await self._app(scope, receive, send)
            return

        async def send_after_drain(message: Message) -> None:
            kind = cast("str", message["type"])
            if kind in ("lifespan.shutdown.complete", "lifespan.shutdown.failed"):
                if kind == "lifespan.shutdown.failed":
                    logfire.warn("MCP server shutdown failed")
                else:
                    logfire.info("MCP server stopped")
                await asyncio.to_thread(self._service.flush)
            await send(message)

        await self._app(scope, receive, send_after_drain)


@final
class _AnswerHealthProbe:
    """Answer the health path itself, so a probe never reaches the MCP app."""

    def __init__(self, app: ASGIApp) -> None:
        """Wrap the app that serves every other request."""
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Answer a probe with the health body and forward anything else."""
        if (
            cast("str", scope["type"]) == "http"
            and cast("str", scope["path"]) == HEALTH_PATH
        ):
            healthy = Response(HEALTH_BODY, media_type="application/json")
            await healthy(scope, receive, send)
            return
        await self._app(scope, receive, send)


def main() -> None:
    """Configure telemetry, then serve Streamable HTTP until stopped."""
    service = telemetry.Service("mcp-server", distributed_tracing=True)
    service.configure()
    settings = Settings.load(os.environ)
    server = Instance.create(result_timeout_seconds=settings.result_timeout_seconds)
    middleware = [
        Middleware(_DrainOnLifespan, service=service),
        Middleware(_AnswerHealthProbe),
    ]
    logfire.info(
        "MCP server starting",
        host=settings.host,
        port=PORT,
        result_timeout_seconds=settings.result_timeout_seconds,
    )
    with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
        server.run(
            transport="http",
            host=settings.host,
            port=PORT,
            path=PATH,
            middleware=middleware,
        )


if __name__ == "__main__":
    main()
