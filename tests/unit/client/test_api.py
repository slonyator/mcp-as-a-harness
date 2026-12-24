import os
import signal
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractAsyncContextManager
from types import FrameType
from typing import Final

import pytest
from logfire.testing import CaptureLogfire
from pydantic import BaseModel, JsonValue, TypeAdapter

from mcp_harness.client.api import App
from mcp_harness.contract import UnavailableError
from mcp_harness.mcp_server import Instance
from tests.conftest import (
    EVENT_TIMEOUT,
    InMemoryClient,
    connect,
    tolerate_unclosed_push_stream,
)
from tests.spans import attribute_levels, logs
from tests.support.asgi import serving
from tests.support.client import (
    INFO,
    ScriptedStart,
    healthy,
    instrumentation_undone,
)
from tests.support.ports import free_port
from tests.support.tasks import ending_tasks


class Response(BaseModel):
    content: dict[str, JsonValue] = {}


class Operation(BaseModel):
    tags: list[str]
    responses: dict[str, Response]


class Components(BaseModel):
    schemas: dict[str, JsonValue]


class Document(BaseModel):
    paths: dict[str, dict[str, Operation]]
    components: Components


DOCUMENT: Final = TypeAdapter(Document)
JSON: Final = {"application/json"}
EVENT_STREAM: Final = {"text/event-stream"}
type Summary = tuple[list[str], dict[str, set[str]]]


def summary(operation: Operation) -> Summary:
    """The tags and content types by status code."""
    content = {
        code: set(response.content) for code, response in operation.responses.items()
    }
    return (operation.tags, content)


POLL_SECONDS: Final = 0.01
_CONNECTED: Final = "client agent connected"
_DISCONNECTED: Final = "client agent disconnected"


def signal_once_listening(port: int, signum: signal.Signals) -> None:
    """Send this process `signum` as soon as something accepts on `port`."""
    deadline = time.monotonic() + EVENT_TIMEOUT
    while time.monotonic() < deadline:
        with socket.socket() as probe:
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                break
        time.sleep(POLL_SECONDS)
    os.kill(os.getpid(), signum)


class TestBuild:
    @pytest.mark.asyncio
    async def test_startup_connects_the_client_before_serving(
        self, capfire: CaptureLogfire
    ) -> None:
        events: list[str] = []
        source = Instance.create()

        def events_connect() -> AbstractAsyncContextManager[InMemoryClient]:
            events.append("client connect")
            return connect(source)

        app = App(events_connect, healthy, ScriptedStart().model, attempts=1).build()
        async with serving(app) as served, ending_tasks(source):
            at_startup = events.copy()
            connected_at_startup = attribute_levels(
                capfire, _CONNECTED, "logfire.level_num"
            )
            disconnected_at_startup = logs(capfire, _DISCONNECTED)
            for text in ("first", "second"):
                response = await served.post_task({"text": text})
                assert response.status_code == 201
        assert at_startup == ["client connect"]
        assert events == ["client connect"]
        assert connected_at_startup == [(INFO, INFO, True)]
        assert disconnected_at_startup == []
        assert attribute_levels(capfire, _CONNECTED, "logfire.level_num") == (
            connected_at_startup
        )
        assert attribute_levels(capfire, _DISCONNECTED, "logfire.level_num") == [
            (INFO, INFO, True)
        ]

    @pytest.mark.asyncio
    async def test_startup_fails_after_the_allowed_attempts(
        self, capfire: CaptureLogfire
    ) -> None:
        events: list[str] = []

        def unreachable() -> AbstractAsyncContextManager[InMemoryClient]:
            events.append("client connect")
            msg = "Client failed to connect: All connection attempts failed"
            raise RuntimeError(msg)

        app = App(unreachable, healthy, "test", attempts=2).build()
        with pytest.raises(UnavailableError, match="after 2 attempts"):
            async with serving(app):
                pytest.fail("started unexpectedly")
        assert events == ["client connect", "client connect"]
        assert logs(capfire, _CONNECTED) == []
        assert logs(capfire, _DISCONNECTED) == []

    @pytest.mark.asyncio
    async def test_openapi_lists_the_task_and_event_operations(self) -> None:
        server = Instance.create()
        app = App(
            lambda: connect(server), healthy, ScriptedStart().model, attempts=1
        ).build()
        async with serving(app) as served:
            response = await served.http.get("/openapi.json")
        assert response.status_code == 200
        document = DOCUMENT.validate_json(response.content)
        assert set(document.paths) == {
            "/tasks",
            "/tasks/{task_id}",
            "/events",
            "/health",
        }
        operations = {
            (path, method): summary(operation)
            for path, methods in document.paths.items()
            for method, operation in methods.items()
        }
        assert operations == {
            ("/tasks", "post"): (
                ["tasks"],
                {"201": JSON, "422": JSON},
            ),
            ("/tasks/{task_id}", "get"): (
                ["tasks"],
                {"200": JSON, "422": JSON},
            ),
            ("/tasks/{task_id}", "delete"): (
                ["tasks"],
                {"204": set(), "422": JSON},
            ),
            ("/events", "get"): (
                ["events"],
                {"200": EVENT_STREAM},
            ),
            ("/health", "get"): (
                ["health"],
                {"200": JSON},
            ),
        }
        assert set(document.components.schemas) == {
            "HTTPValidationError",
            "NewTask",
            "Receipt",
            "Snapshot",
            "TaskResult",
            "Translation",
            "ValidationError",
        }


class TestServe:
    @pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
    def test_serve_returns_after_a_signal_stops_the_server(
        self, signum: signal.Signals, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        killed: list[int] = []

        def would_kill(received: int, _frame: FrameType | None) -> None:
            killed.append(received)

        server = Instance.create()
        app = App(lambda: connect(server), healthy, "test", attempts=1)
        port = free_port()
        previous = signal.signal(signal.SIGTERM, would_kill)
        try:
            with (
                tolerate_unclosed_push_stream(),
                instrumentation_undone(monkeypatch),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                signalling = pool.submit(signal_once_listening, port, signum)
                app.serve("127.0.0.1", port)
                signalling.result(EVENT_TIMEOUT)
            assert signal.getsignal(signal.SIGTERM) is would_kill
        except KeyboardInterrupt:
            pytest.fail("the interrupt escaped App.serve")
        finally:
            _ = signal.signal(signal.SIGTERM, previous)
        assert killed == []
