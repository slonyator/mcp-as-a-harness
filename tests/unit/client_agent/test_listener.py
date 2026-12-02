import asyncio
from collections.abc import AsyncGenerator
from typing import Final, final

import pytest
from fastmcp_events import EventOccurrence
from logfire.testing import CaptureLogfire

from mcp_harness.client_agent.api import create_app
from mcp_harness.contract import TASK_COMPLETED
from tests.conftest import EVENT_TIMEOUT, connect, listen, tolerate_unclosed_push_stream
from tests.spans import logs
from tests.unit.client_agent.asgi import serving
from tests.unit.client_agent.support import (
    counted_server,
    create_and_complete,
    logged_task_ids,
    wait_for_logs,
)

RESULT_LOG: Final = "task result {task_id}"


@final
class Replay:
    """A stream of already received occurrences."""

    cursor: str | None = None

    def __init__(self, occurrences: list[EventOccurrence]) -> None:
        self._occurrences = occurrences
        self.ended = asyncio.Event()

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        for occurrence in self._occurrences:
            yield occurrence
        self.ended.set()


class TestStartListener:
    @pytest.mark.asyncio
    async def test_each_completion_is_fetched_and_logged_once_without_subscribers(
        self, capfire: CaptureLogfire
    ) -> None:
        server, fetches = counted_server()
        app = create_app(lambda: connect(server), server, "test", attempts=1)
        with tolerate_unclosed_push_stream():
            async with serving(app), connect(server) as worker:
                task = await create_and_complete(worker, "Some text.")
                await wait_for_logs(capfire, RESULT_LOG, 1)
        [log] = logs(capfire, RESULT_LOG)
        assert log.attributes is not None
        assert log.attributes["task_id"] == task.task_id
        assert log.attributes["logfire.msg"] == f"task result {task.task_id}"
        assert fetches.calls == 1
        assert logs(capfire, "completion listener failed") == []

    @pytest.mark.asyncio
    async def test_a_replayed_completion_is_fetched_and_logged_once(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        server, fetches = counted_server()
        with tolerate_unclosed_push_stream():
            async with connect(server) as worker:
                received = await listen(worker, TASK_COMPLETED)
                task = await create_and_complete(worker, "Some text.")
                [occurrence] = await received
            replayed = Replay([occurrence, occurrence])

            async def subscribe(_client: object) -> Replay:
                return replayed

            monkeypatch.setattr(
                "mcp_harness.client_agent.api.subscribe_from_now", subscribe
            )
            app = create_app(lambda: connect(server), server, "test", attempts=1)
            async with serving(app):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    _ = await replayed.ended.wait()
        assert logged_task_ids(capfire, RESULT_LOG) == [task.task_id]
        assert fetches.calls == 1
