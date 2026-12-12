"""Serve the MCP server over Streamable HTTP."""

import os
from collections.abc import Mapping
from typing import Final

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


def main() -> None:
    """Configure telemetry, then serve Streamable HTTP until stopped."""
    telemetry.configure("mcp-server", distributed_tracing=True)
    host = os.environ.get("MCP_HARNESS_HOST", DEFAULT_HOST)
    server = create_server(result_timeout_seconds=read_result_timeout(os.environ))
    with telemetry.ExpectedOutcomes(EXPECTED_OUTCOMES):
        server.run(transport="http", host=host, port=PORT, path=PATH)


if __name__ == "__main__":
    main()
