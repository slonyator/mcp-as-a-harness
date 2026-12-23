"""Serve the MCP server over Streamable HTTP."""

import os
import signal
from typing import Final

import logfire

from mcp_harness import telemetry
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server.deployment import Deployment
from mcp_harness.mcp_server.settings import Settings

PORT = 8000
EXPECTED_OUTCOMES: Final = (
    *(
        telemetry.Outcome(method=method, code="-32602", message=r"Task .+ not found")
        for method in ("tasks/get", "tasks/cancel")
    ),
)
"""A status read or a cancel of an unknown Task is the client's miss."""


def main() -> None:
    """Configure telemetry, then serve Streamable HTTP until stopped.

    Uvicorn raises a stop signal again once it has shut down. SIGINT has its
    default action meanwhile, so it then ends the process as SIGTERM does.
    Python's own handler would only cancel the main task, whose teardown waits
    for every waiting task.
    """
    service = telemetry.Service("mcp-server", distributed_tracing=True)
    service.configure()
    settings = Settings.load(os.environ)
    server = Instance.create(result_timeout_seconds=settings.result_timeout_seconds)
    logfire.info(
        "MCP server starting",
        host=settings.host,
        port=PORT,
        result_timeout_seconds=settings.result_timeout_seconds,
    )
    allowed_hosts = [*settings.allowed_hosts]
    previous = signal.signal(signal.SIGINT, signal.SIG_DFL)
    try:
        with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
            server.run(
                transport="http",
                host=settings.host,
                port=PORT,
                path=Deployment.PATH,
                host_origin_protection=True,
                allowed_hosts=allowed_hosts,
                middleware=Deployment.middleware(service),
            )
    finally:
        _ = signal.signal(signal.SIGINT, previous)


if __name__ == "__main__":
    main()
