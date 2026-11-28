import pytest

from mcp_harness import telemetry


def test_configure_sends_only_with_token(monkeypatch: pytest.MonkeyPatch) -> None:
    received: list[tuple[str, str]] = []

    def configure(*, service_name: str, send_to_logfire: str) -> None:
        received.append((service_name, send_to_logfire))

    monkeypatch.setattr("logfire.configure", configure)
    telemetry.configure("svc")
    assert received == [("svc", "if-token-present")]
