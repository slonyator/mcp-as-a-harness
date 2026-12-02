"""Serve the client agent over HTTP: `python -m mcp_harness.client_agent`."""

import functools
import os
from typing import Final

import logfire
import uvicorn
from fastmcp.client.transports import StreamableHttpTransport

from mcp_harness import telemetry
from mcp_harness.client_agent import api, connection
from mcp_harness.client_agent.serving import Server

DEFAULT_MCP_URL: Final = "http://127.0.0.1:8000/mcp"
DEFAULT_CONNECT_ATTEMPTS: Final = 20
DEFAULT_HOST: Final = "127.0.0.1"
DEFAULT_PORT: Final = 8001
SHUTDOWN_TIMEOUT_SECONDS: Final = 5
"""The server ends the event streams itself; this bounds any other request."""
MODEL_UNSET_MESSAGE: Final = (
    "MCP_HARNESS_MODEL is not set; set it to a PydanticAI model string such as "
    "openai:<model> or anthropic:<model>."
)


def main() -> None:
    """Configure telemetry, serve the instrumented app until stopped, then flush."""
    telemetry.configure("client-agent")
    logfire.instrument_pydantic_ai()
    model = os.environ.get("MCP_HARNESS_MODEL", "")
    if not model:
        raise SystemExit(MODEL_UNSET_MESSAGE)
    url = os.environ.get("MCP_HARNESS_MCP_URL", DEFAULT_MCP_URL)
    attempts = int(
        os.environ.get("MCP_HARNESS_CONNECT_ATTEMPTS", str(DEFAULT_CONNECT_ATTEMPTS))
    )
    host = os.environ.get("MCP_HARNESS_CLIENT_HOST", DEFAULT_HOST)
    port = int(os.environ.get("MCP_HARNESS_CLIENT_PORT", str(DEFAULT_PORT)))
    connect = functools.partial(connection.open_client, url)
    wiring = api.CompletionWiring[StreamableHttpTransport]()
    app = api.create_app(connect, url, model, attempts=attempts, wiring=wiring)
    _ = logfire.instrument_fastapi(app)
    config = uvicorn.Config(
        app, host=host, port=port, timeout_graceful_shutdown=SHUTDOWN_TIMEOUT_SECONDS
    )
    try:
        Server(config, wiring.completions).run()
    finally:
        _ = logfire.force_flush()


if __name__ == "__main__":
    main()
