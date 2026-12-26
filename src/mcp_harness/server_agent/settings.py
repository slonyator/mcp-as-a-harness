"""Environment configuration of the event agent."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Self

MODEL_VAR: Final = "MODEL"
MCP_URL_VAR: Final = "MCP_URL"
ATTEMPTS_VAR: Final = "CONNECT_ATTEMPTS"
WORKER_ID_VAR: Final = "WORKER_ID"
DEFAULT_MCP_URL: Final = "http://127.0.0.1:8000/mcp"
DEFAULT_ATTEMPTS: Final = 20


class InvalidError(ValueError):
    """The environment does not configure the event agent correctly."""


@dataclass(frozen=True, slots=True)
class Settings:
    """Validated event-agent configuration."""

    model: str
    mcp_url: str
    connect_attempts: int
    worker_id: str | None

    @classmethod
    def load(cls, environ: Mapping[str, str]) -> Self:
        """Read the configuration, failing with a message naming the variable."""
        model = environ.get(MODEL_VAR, "").strip()
        if not model:
            msg = f"{MODEL_VAR} is not set; set it to a model such as openai:<model>"
            raise InvalidError(msg)
        return cls(
            model=model,
            mcp_url=environ.get(MCP_URL_VAR, DEFAULT_MCP_URL),
            connect_attempts=cls._attempts(environ.get(ATTEMPTS_VAR)),
            worker_id=cls.identify(environ),
        )

    @staticmethod
    def identify(environ: Mapping[str, str]) -> str | None:
        """Read the worker id alone, which no other variable can make invalid.

        The entry point names its telemetry after the id before the rest of
        the environment is validated.
        """
        return environ.get(WORKER_ID_VAR, "").strip() or None

    @staticmethod
    def _attempts(raw: str | None) -> int:
        if raw is None:
            return DEFAULT_ATTEMPTS
        if not raw.isdecimal() or int(raw) < 1:
            msg = f"{ATTEMPTS_VAR} must be a positive integer, got {raw!r}"
            raise InvalidError(msg)
        return int(raw)
