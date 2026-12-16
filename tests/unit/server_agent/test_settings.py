"""Environment configuration of the event agent."""

import pytest

from mcp_harness.server_agent.settings import (
    InvalidError,
    Settings,
)


class TestLoad:
    def test_defaults(self) -> None:
        settings = Settings.load({"MODEL": "openai:gpt-test"})
        assert settings == Settings(
            model="openai:gpt-test",
            mcp_url="http://127.0.0.1:8000/mcp",
            connect_attempts=20,
        )

    def test_explicit_values(self) -> None:
        settings = Settings.load(
            {
                "MODEL": "anthropic:claude-test",
                "MCP_URL": "http://mcp-server:8000/mcp",
                "CONNECT_ATTEMPTS": "3",
            }
        )
        assert settings == Settings(
            model="anthropic:claude-test",
            mcp_url="http://mcp-server:8000/mcp",
            connect_attempts=3,
        )

    @pytest.mark.parametrize("value", [None, "", "   "])
    def test_missing_model_is_an_error(self, value: str | None) -> None:
        environ = {} if value is None else {"MODEL": value}
        with pytest.raises(InvalidError, match="MODEL is not set"):
            _ = Settings.load(environ)

    @pytest.mark.parametrize("value", ["0", "-1", "abc", "2.5", ""])
    def test_invalid_attempts_is_an_error(self, value: str) -> None:
        environ = {"MODEL": "test", "CONNECT_ATTEMPTS": value}
        with pytest.raises(InvalidError, match="CONNECT_ATTEMPTS"):
            _ = Settings.load(environ)
