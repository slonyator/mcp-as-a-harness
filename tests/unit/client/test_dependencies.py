import asyncio

import pytest
from logfire.testing import CaptureLogfire
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

from mcp_harness.client import dependencies
from mcp_harness.client.broadcast import Waits
from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.dependencies import (
    Provider,
    State,
    StateRequest,
)
from mcp_harness.client.gateway import Snapshot, TaskServer
from mcp_harness.client.review import Reviewer
from mcp_harness.client.tasks import Launcher, Source
from mcp_harness.contract import HEALTH_BODY, HEALTH_PATH, Session, UnavailableError
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.support.client import FastPolls, request_link
from tests.support.http_server import RestartableMcpServer
from tests.support.tasks import RESULT, TEXT, hand_back_when_waiting
from tests.support.unreachable import silent_health_app


def app_state(url: Source | None = None) -> State:
    server = TaskServer(Session(lambda: connect(Instance.create()), attempts=1))
    return {
        "url": url or "http://mcp-server:8000/mcp",
        "launcher": Launcher(Instance.create(), "test"),
        "coordinator": Coordinator(server, Reviewer("test")),
        "waits": Waits(),
    }


def request_of(state: State) -> StateRequest:
    scope: dict[str, str | State] = {"type": "http", "state": state}
    return StateRequest(scope)


class TestLauncher:
    def test_returns_the_launcher_the_lifespan_built(self) -> None:
        state = app_state()

        assert Provider.launcher(request_of(state)) is state["launcher"]


class TestAddress:
    def test_returns_the_url_of_the_mcp_server(self) -> None:
        state = app_state("http://mcp-server:8000/mcp")

        assert Provider.address(request_of(state)) == "http://mcp-server:8000/mcp"

    def test_a_server_without_a_url_is_unavailable(self) -> None:
        state = app_state(Instance.create())

        with pytest.raises(UnavailableError):
            _ = Provider.address(request_of(state))


async def healthy(_request: Request) -> Response:
    return Response(HEALTH_BODY, media_type="application/json")


class TestHealth:
    @pytest.mark.asyncio
    async def test_returns_when_the_server_is_healthy(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(Starlette(routes=[Route(HEALTH_PATH, healthy)]))
            await Provider.health(mcp.url)

    @pytest.mark.asyncio
    async def test_a_server_that_does_not_answer_in_time_is_unavailable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(dependencies, "PROBE_TIMEOUT_SECONDS", 0.1)
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(silent_health_app())
            with pytest.raises(UnavailableError):
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await Provider.health(mcp.url)


class TestCoordinator:
    def test_returns_the_coordinator_the_lifespan_built(self) -> None:
        state = app_state()

        assert Provider.coordinator(request_of(state)) is state["coordinator"]


class TestWaits:
    def test_returns_the_waits_the_lifespan_runs(self) -> None:
        state = app_state()

        assert Provider.waits(request_of(state)) is state["waits"]


class TestStream:
    @pytest.mark.asyncio
    async def test_returns_the_outcomes_published_from_now(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        waits = Waits()
        with tolerate_unclosed_push_stream():
            async with (
                connect(mcp) as client,
                Session(lambda: connect(mcp), attempts=1) as session,
            ):
                server = TaskServer(session, sleep=FastPolls())
                coordinator = Coordinator(server, Reviewer("test"))
                async with waits.running(server, coordinator):
                    stream = Provider.stream(waits)
                    task_id = await waits.start(client, TEXT, request_link())
                    await hand_back_when_waiting(client, capfire, task_id)
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        received = await anext(stream, None)

        assert received == Snapshot(task_id=task_id, status="completed", result=RESULT)
