"""The real Docker Compose stack, one throwaway project per test module."""

import logging
import uuid
from collections.abc import Iterator

import pytest

from tests.e2e.stack import (
    ROOT,
    STARTUP_TIMEOUT,
    TIMER_DELAY_SECONDS,
    Stack,
    compose,
    free_port,
    wait_for_log,
)

LOGGER = logging.getLogger(__name__)


@pytest.fixture(scope="module")
def stack() -> Iterator[Stack]:
    """Start the three services in a unique Compose project."""
    if not (ROOT / ".env").is_file():
        pytest.skip("e2e needs a .env with a real provider key")
    project = f"mcp-harness-e2e-{uuid.uuid4().hex[:8]}"
    running = Stack(project, free_port(), free_port(), TIMER_DELAY_SECONDS)
    try:
        _ = compose(running, "up", "--build", "-d")
        _ = wait_for_log(
            running, "server-agent", "subscribed to task.created", STARTUP_TIMEOUT
        )
        _ = wait_for_log(running, "client-agent", "Uvicorn running on", STARTUP_TIMEOUT)
        LOGGER.info("compose project %s on port %d", project, running.port)
        yield running
    finally:
        _ = compose(running, "down", "--rmi", "local", "-v", "--remove-orphans")
