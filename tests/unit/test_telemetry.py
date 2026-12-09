import pytest

from mcp_harness import telemetry


class TestConfigure:
    def test_sends_only_when_a_token_is_present(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        received: list[tuple[str, str, bool | None]] = []

        def configure(
            *,
            service_name: str,
            send_to_logfire: str,
            distributed_tracing: bool | None,
        ) -> None:
            received.append((service_name, send_to_logfire, distributed_tracing))

        monkeypatch.setattr("logfire.configure", configure)

        telemetry.configure("svc")

        assert received == [("svc", "if-token-present", None)]

    def test_passes_distributed_tracing_through(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        received: list[bool | None] = []

        def configure(
            *,
            service_name: str,
            send_to_logfire: str,
            distributed_tracing: bool | None,
        ) -> None:
            _ = (service_name, send_to_logfire)
            received.append(distributed_tracing)

        monkeypatch.setattr("logfire.configure", configure)

        telemetry.configure("svc", distributed_tracing=True)

        assert received == [True]
