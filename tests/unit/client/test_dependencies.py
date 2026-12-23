import asyncio

import pytest

from mcp_harness.client.agent import Agent
from mcp_harness.client.broadcast import Subscribers
from mcp_harness.client.coordination import Coordinator
from mcp_harness.client.dependencies import (
    HealthCheck,
    Provider,
    State,
    StateRequest,
)
from mcp_harness.client.gateway import Snapshot, TaskServer
from mcp_harness.contract import Session
from mcp_harness.mcp_server import Instance
from tests.conftest import EVENT_TIMEOUT, connect
from tests.support.client import healthy


def app_state(health: HealthCheck = healthy) -> State:
    server = TaskServer(Session(lambda: connect(Instance.create()), attempts=1))
    return {
        "health": health,
        "coordinator": Coordinator(server, Agent("test", server), Subscribers()),
        "subscribers": Subscribers(),
    }


def request_of(state: State) -> StateRequest:
    scope: dict[str, str | State] = {"type": "http", "state": state}
    return StateRequest(scope)


class TestHealth:
    @pytest.mark.asyncio
    async def test_runs_the_health_check_of_the_request_state_once(self) -> None:
        probes: list[str] = []

        async def check() -> None:
            probes.append("probed")

        await Provider.health(request_of(app_state(check)))

        assert probes == ["probed"]


class TestCoordinator:
    def test_returns_the_coordinator_the_lifespan_built(self) -> None:
        state = app_state()

        assert Provider.coordinator(request_of(state)) is state["coordinator"]


class TestStream:
    @pytest.mark.asyncio
    async def test_returns_the_outcomes_published_from_now(self) -> None:
        state = app_state()
        earlier = Snapshot(task_id="earlier", status="cancelled")
        published = Snapshot(task_id="published", status="cancelled")
        state["subscribers"].publish(earlier)
        stream = Provider.stream(request_of(state))

        state["subscribers"].publish(published)
        async with asyncio.timeout(EVENT_TIMEOUT):
            received = await anext(stream, None)

        assert received == published
