"""Environment configuration of the MCP server."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Self

from mcp_harness.mcp_server.server import (
    DEFAULT_RESULT_TIMEOUT_SECONDS,
    EXECUTION_TTL,
)

HOST_VAR: Final = "SERVER_HOST"
ALLOWED_HOSTS_VAR: Final = "SERVER_ALLOWED_HOSTS"
RESULT_TIMEOUT_ENV: Final = "RESULT_TIMEOUT_SECONDS"
DEFAULT_HOST: Final = "127.0.0.1"


@dataclass(frozen=True, slots=True)
class Settings:
    """Validated MCP server configuration."""

    host: str
    result_timeout_seconds: float
    allowed_hosts: tuple[str, ...]

    @classmethod
    def load(cls, environ: Mapping[str, str]) -> Self:
        """Read the configuration; an invalid result bound exits with a message."""
        return cls(
            host=environ.get(HOST_VAR, DEFAULT_HOST),
            result_timeout_seconds=cls._result_timeout(environ),
            allowed_hosts=tuple(
                name.strip()
                for name in environ.get(ALLOWED_HOSTS_VAR, "").split(",")
                if name.strip()
            ),
        )

    @staticmethod
    def _result_timeout(environ: Mapping[str, str]) -> float:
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
