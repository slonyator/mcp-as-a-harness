"""Serve the MCP server over Streamable HTTP."""

import os

from mcp_harness import telemetry
from mcp_harness.mcp_server import create_server
from mcp_harness.mcp_server.timer import read_autonomous_delay

PORT = 8000
PATH = "/mcp"
DEFAULT_HOST = "127.0.0.1"


def main() -> None:
    """Configure telemetry, then serve Streamable HTTP until stopped."""
    telemetry.configure("mcp-server")
    host = os.environ.get("MCP_HARNESS_HOST", DEFAULT_HOST)
    delay = read_autonomous_delay(os.environ)
    server = create_server(autonomous_delay_seconds=delay)
    server.run(transport="http", host=host, port=PORT, path=PATH)


if __name__ == "__main__":
    main()
