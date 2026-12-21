"""The event agent's run against in-memory servers."""

import asyncio
import signal

import pytest
from logfire.testing import CaptureLogfire

from mcp_harness.contract import UnavailableError
from mcp_harness.mcp_server import Instance
from mcp_harness.server_agent.running import Running
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream
from tests.spans import ERROR_LEVEL, error_records, exception_types, logs
from tests.support.client import INFO, wait_for_logs
from tests.support.server_agent import RecordingModel, served
from tests.support.unreachable import down_server

pytestmark = pytest.mark.asyncio

SUBSCRIBED = "subscribed to {event_type}"


class TestRun:
    async def test_sigterm_stops_the_listener_once(
        self, capfire: CaptureLogfire
    ) -> None:
        running = Running(
            served(Instance.create()), RecordingModel().worker(), attempts=1
        )
        with tolerate_unclosed_push_stream():
            listening = asyncio.create_task(running.run())
            await wait_for_logs(capfire, SUBSCRIBED, 2)
            signal.raise_signal(signal.SIGTERM)
            signal.raise_signal(signal.SIGTERM)
            async with asyncio.timeout(EVENT_TIMEOUT):
                await listening
        [stopping] = logs(capfire, "event agent stopping")
        assert (stopping.attributes or {})["logfire.level_num"] == INFO
        assert logs(capfire, "event agent failed") == []
        assert error_records(capfire) == []

    async def test_a_failed_listener_is_logged_once_and_propagates(
        self, capfire: CaptureLogfire
    ) -> None:
        running = Running(served(down_server()), RecordingModel().worker(), attempts=1)
        with pytest.raises(UnavailableError):
            await running.run()
        [failed] = logs(capfire, "event agent failed")
        attributes = failed.attributes or {}
        assert attributes["logfire.level_num"] == ERROR_LEVEL
        assert attributes["error_type"] == UnavailableError.__qualname__
        assert exception_types(failed) == []
