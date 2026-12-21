"""Serve the client agent over HTTP: `python -m mcp_harness.client`."""

import functools
import os
from typing import Final

import logfire
from fastmcp_events import EventsClientExtension

from mcp_harness import telemetry
from mcp_harness.client.api import App
from mcp_harness.client.dependencies import PROBE_TIMEOUT_SECONDS
from mcp_harness.client.gateway import TIMEOUT_SECONDS
from mcp_harness.contract import Probe, Session

DEFAULT_MCP_URL: Final = "http://127.0.0.1:8000/mcp"
DEFAULT_CONNECT_ATTEMPTS: Final = 20
DEFAULT_HOST: Final = "127.0.0.1"
DEFAULT_PORT: Final = 8001
MODEL_UNSET_MESSAGE: Final = (
    "MODEL is not set; set it to a PydanticAI model string such as "
    "openai:<model> or anthropic:<model>."
)


def main() -> None:
    """Configure telemetry, serve the instrumented app until stopped, then flush."""
    service = telemetry.Service("client-agent")
    service.configure()
    logfire.instrument_pydantic_ai()
    model = os.environ.get("MODEL", "")
    if not model:
        raise SystemExit(MODEL_UNSET_MESSAGE)
    url = os.environ.get("MCP_URL", DEFAULT_MCP_URL)
    attempts = int(os.environ.get("CONNECT_ATTEMPTS", str(DEFAULT_CONNECT_ATTEMPTS)))
    host = os.environ.get("CLIENT_HOST", DEFAULT_HOST)
    port = int(os.environ.get("CLIENT_PORT", str(DEFAULT_PORT)))
    connect = functools.partial(
        Session.http, url, EventsClientExtension(), timeout=TIMEOUT_SECONDS
    )
    health = functools.partial(Probe.check, url, PROBE_TIMEOUT_SECONDS)
    try:
        App(connect, health, model, attempts=attempts).serve(host, port)
    except SystemExit:
        logfire.error(
            "client agent failed to serve on {host}:{port}", host=host, port=port
        )
        raise
    finally:
        service.flush()


if __name__ == "__main__":
    main()
