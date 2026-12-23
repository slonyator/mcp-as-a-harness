"""Environment configuration of the MCP server."""

import pytest

from mcp_harness.mcp_server.settings import Settings


class TestLoad:
    def test_defaults(self) -> None:
        assert Settings.load({}) == Settings(
            host="127.0.0.1", result_timeout_seconds=300.0, allowed_hosts=()
        )

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("", ()),
            (" ", ()),
            ("mcp-server", ("mcp-server",)),
            (" mcp-server , other ,", ("mcp-server", "other")),
        ],
        ids=["empty", "blank", "one", "several"],
    )
    def test_reads_the_allowed_hosts(self, raw: str, expected: tuple[str, ...]) -> None:
        settings = Settings.load({"SERVER_ALLOWED_HOSTS": raw})
        assert settings.allowed_hosts == expected

    def test_reads_the_host(self) -> None:
        settings = Settings.load({"SERVER_HOST": "10.0.0.5"})
        assert settings.host == "10.0.0.5"

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [("", 300.0), ("  ", 300.0), ("2.5", 2.5), ("899.5", 899.5)],
        ids=["empty", "blank", "small", "large"],
    )
    def test_reads_the_result_timeout(self, raw: str, expected: float) -> None:
        settings = Settings.load({"RESULT_TIMEOUT_SECONDS": raw})
        assert settings.result_timeout_seconds == expected

    @pytest.mark.parametrize("raw", ["abc", "0", "-1", "900", "1e3", "nan", "inf"])
    def test_exits_naming_the_variable_on_an_invalid_result_timeout(
        self, raw: str
    ) -> None:
        with pytest.raises(SystemExit) as exited:
            _ = Settings.load({"RESULT_TIMEOUT_SECONDS": raw})
        assert isinstance(exited.value.code, str)
        assert "RESULT_TIMEOUT_SECONDS" in exited.value.code
