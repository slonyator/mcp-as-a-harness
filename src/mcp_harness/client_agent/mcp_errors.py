"""The MCP SDK's protocol error, as a type the strict modules can name."""

from typing import Final

from mcp import MCPError

PROTOCOL_ERROR: Final[type[Exception]] = MCPError
"""What a request raises for an error response, a timeout or a closed connection."""
