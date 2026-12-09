"""Logfire configuration shared by every service entry point."""

import logfire


def configure(service_name: str, *, distributed_tracing: bool | None = None) -> None:
    """Configure Logfire for a service, sending only when a token is present."""
    _ = logfire.configure(
        service_name=service_name,
        send_to_logfire="if-token-present",
        distributed_tracing=distributed_tracing,
    )
