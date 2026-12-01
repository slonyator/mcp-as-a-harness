"""Serve the client agent over HTTP: `python -m mcp_harness.client_agent`."""

import functools
import os
from typing import Final

import logfire
import uvicorn

from mcp_harness import telemetry
from mcp_harness.client_agent import api, connection

DEFAULT_MCP_URL: Final = "http://127.0.0.1:8000/mcp"
DEFAULT_CONNECT_ATTEMPTS: Final = 20
DEFAULT_HOST: Final = "127.0.0.1"
DEFAULT_PORT: Final = 8001
# An open event stream never finishes on its own, so shutdown must not wait for it.
SHUTDOWN_TIMEOUT_SECONDS: Final = 5
MODEL_UNSET_MESSAGE: Final = (
    "MCP_HARNESS_MODEL is not set; set it to a PydanticAI model string such as "
    "openai:<model> or anthropic:<model>."
)


def main() -> None:
    """Configure telemetry, then serve the instrumented app until stopped."""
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
    app = api.create_app(connect, url, model, attempts=attempts)
    _ = logfire.instrument_fastapi(app)
    uvicorn.run(
        app, host=host, port=port, timeout_graceful_shutdown=SHUTDOWN_TIMEOUT_SECONDS
    )


if __name__ == "__main__":
    main()
