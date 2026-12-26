"""The real Docker Compose stack, one throwaway project per test module."""

import logging
import uuid
from collections.abc import Iterator

import pytest

from tests.e2e.stack import (
    ROOT,
    SERVICES,
    STARTUP_TIMEOUT,
    SUBSCRIBED,
    Stack,
    compose,
    end_lifetimes,
    service_lifetime,
    timestamp,
    wait_for_log,
)
from tests.support.ports import free_ports

LOGGER = logging.getLogger(__name__)


@pytest.fixture(scope="module")
def profiles() -> tuple[str, ...]:
    """The Compose profiles a module activates, each naming the event agent it adds.

    A module overrides this fixture to start more event agents than one.
    """
    return ()


@pytest.fixture(scope="module")
def stack(profiles: tuple[str, ...]) -> Iterator[Stack]:
    """Start the three services, and those of `profiles`, in a unique project."""
    if not (ROOT / ".env").is_file():
        pytest.skip("e2e needs a .env with a real provider key")
    project = f"mcp-harness-e2e-{uuid.uuid4().hex[:8]}"
    first, second = free_ports(2)
    running = Stack(project, first, second, profiles)
    try:
        LOGGER.info("compose project %s starting %s", project, timestamp())
        _ = compose(running, "up", "--build", "-d")
        _ = wait_for_log(running, "worker-agent-1", SUBSCRIBED, STARTUP_TIMEOUT)
        for added in profiles:
            _ = wait_for_log(running, added, SUBSCRIBED, STARTUP_TIMEOUT)
        _ = wait_for_log(running, "client-agent", "Uvicorn running on", STARTUP_TIMEOUT)
        for service in (*SERVICES, *profiles):
            LOGGER.info(
                "project=%s ready %s", project, service_lifetime(running, service)
            )
        yield running
    finally:
        try:
            active = compose(running, "ps", "--services", "--status", "running").split()
            _ = end_lifetimes(
                running,
                "stop",
                *(service_lifetime(running, service) for service in active),
            )
        finally:
            _ = compose(running, "down", "--rmi", "local", "-v", "--remove-orphans")
            LOGGER.info("compose project %s removed %s", project, timestamp())
