import asyncio

import pytest
from logfire.testing import CaptureLogfire
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

from mcp_harness.client import dependencies
from mcp_harness.client.broadcast import Streams
from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.dependencies import (
    HealthCheck,
    Provider,
    State,
    StateRequest,
)
from mcp_harness.client.gateway import Snapshot, TaskServer
from mcp_harness.client.review import Reviewer
from mcp_harness.contract import HEALTH_BODY, HEALTH_PATH, Session, UnavailableError
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.support.client import FastPolls, healthy, http_health
from tests.support.http_server import RestartableMcpServer
from tests.support.tasks import RESULT, TEXT, hand_back_when_waiting
from tests.support.unreachable import silent_health_app


def app_state(health: HealthCheck = healthy) -> State:
    server = TaskServer(Session(lambda: connect(Instance.create()), attempts=1))
    return {
        "health": health,
        "coordinator": Coordinator(server, Reviewer("test"), Streams()),
        "streams": Streams(),
    }


def request_of(state: State) -> StateRequest:
    scope: dict[str, str | State] = {"type": "http", "state": state}
    return StateRequest(scope)


async def health_answer(_request: Request) -> Response:
    return Response(HEALTH_BODY, media_type="application/json")


class TestHealth:
    @pytest.mark.asyncio
    async def test_returns_when_the_server_is_healthy(self) -> None:
        async with RestartableMcpServer() as mcp:
            await mcp.stop()
            await mcp.start(Starlette(routes=[Route(HEALTH_PATH, health_answer)]))
            await Provider.health(request_of(app_state(http_health(mcp.url))))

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
                    await Provider.health(request_of(app_state(http_health(mcp.url))))


class TestCoordinator:
    def test_returns_the_coordinator_the_lifespan_built(self) -> None:
        state = app_state()

        assert Provider.coordinator(request_of(state)) is state["coordinator"]


class TestStreams:
    def test_returns_the_streams_the_lifespan_publishes_to(self) -> None:
        state = app_state()

        assert Provider.streams(request_of(state)) is state["streams"]


class TestStream:
    @pytest.mark.asyncio
    async def test_returns_the_outcomes_published_from_now(
        self, capfire: CaptureLogfire
    ) -> None:
        mcp = Instance.create(result_timeout_seconds=EVENT_TIMEOUT)
        streams = Streams()
        with tolerate_unclosed_push_stream():
            async with (
                connect(mcp) as client,
                Session(lambda: connect(mcp), attempts=1) as session,
            ):
                server = TaskServer(session, sleep=FastPolls())
                coordinator = Coordinator(server, Reviewer("test"), streams)
                async with coordinator.running():
                    stream = Provider.stream(streams)
                    task_id = await coordinator.start(TEXT)
                    await hand_back_when_waiting(client, capfire, task_id)
                    async with asyncio.timeout(EVENT_TIMEOUT):
                        received = await anext(stream, None)

        assert received == Snapshot(task_id=task_id, status="completed", result=RESULT)
