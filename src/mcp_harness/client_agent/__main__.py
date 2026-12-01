"""Run the interactive client agent against the MCP server."""

import asyncio
import functools
import os
from typing import Final

import logfire

from mcp_harness import telemetry
from mcp_harness.client_agent import cli, connection

DEFAULT_MCP_URL: Final = "http://127.0.0.1:8000/mcp"
DEFAULT_CONNECT_ATTEMPTS: Final = 20
MODEL_UNSET_MESSAGE: Final = (
    "MCP_HARNESS_MODEL is not set; set it to a PydanticAI model string such as "
    "openai:<model> or anthropic:<model>."
)


def main() -> None:
    """Configure telemetry, then run the CLI until EOF."""
    telemetry.configure("client-agent")
    logfire.instrument_pydantic_ai()
    model = os.environ.get("MCP_HARNESS_MODEL", "")
    if not model:
        raise SystemExit(MODEL_UNSET_MESSAGE)
    url = os.environ.get("MCP_HARNESS_MCP_URL", DEFAULT_MCP_URL)
    attempts = int(
        os.environ.get("MCP_HARNESS_CONNECT_ATTEMPTS", str(DEFAULT_CONNECT_ATTEMPTS))
    )
    connect = functools.partial(connection.open_client, url)
    try:
        asyncio.run(cli.serve(connect, url, model, attempts=attempts))
    except connection.ConnectionFailedError as error:
        raise SystemExit(str(error)) from error


if __name__ == "__main__":
    main()
