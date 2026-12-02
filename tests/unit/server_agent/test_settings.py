"""Environment configuration of the event agent."""

import pytest

from mcp_harness.server_agent.settings import (
    DEFAULT_ATTEMPTS,
    DEFAULT_MCP_URL,
    Settings,
    SettingsError,
    load_settings,
)


class TestLoadSettings:
    def test_defaults(self) -> None:
        settings = load_settings({"MCP_HARNESS_MODEL": "openai:gpt-test"})
        assert settings == Settings(
            model="openai:gpt-test", mcp_url=DEFAULT_MCP_URL, connect_attempts=20
        )
        assert DEFAULT_MCP_URL == "http://127.0.0.1:8000/mcp"
        assert DEFAULT_ATTEMPTS == 20

    def test_explicit_values(self) -> None:
        settings = load_settings(
            {
                "MCP_HARNESS_MODEL": "anthropic:claude-test",
                "MCP_HARNESS_MCP_URL": "http://mcp-server:8000/mcp",
                "MCP_HARNESS_CONNECT_ATTEMPTS": "3",
            }
        )
        assert settings == Settings(
            model="anthropic:claude-test",
            mcp_url="http://mcp-server:8000/mcp",
            connect_attempts=3,
        )

    @pytest.mark.parametrize("value", [None, "", "   "])
    def test_missing_model_is_an_error(self, value: str | None) -> None:
        environ = {} if value is None else {"MCP_HARNESS_MODEL": value}
        with pytest.raises(SettingsError, match="MCP_HARNESS_MODEL is not set"):
            _ = load_settings(environ)

    @pytest.mark.parametrize("value", ["0", "-1", "abc", "2.5", ""])
    def test_invalid_attempts_is_an_error(self, value: str) -> None:
        environ = {"MCP_HARNESS_MODEL": "test", "MCP_HARNESS_CONNECT_ATTEMPTS": value}
        with pytest.raises(SettingsError, match="MCP_HARNESS_CONNECT_ATTEMPTS"):
            _ = load_settings(environ)
