import asyncio

import httpx2
import pytest
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from mcp_harness.client_agent.agent import (
    AgentUnavailableError,
    NoTaskCreatedError,
    create_agent,
    handle_input,
)
from mcp_harness.client_agent.connection import PROTOCOL_ERROR, open_client
from mcp_harness.contract import (
    CREATE_TASK,
    GET_TASK,
    get_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect
from tests.e2e.stack import free_port
from tests.support.client_agent import REPLY, CreateTaskModel
from tests.support.http_server import RestartableMcpServer


def only_talks(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
    return ModelResponse(parts=[TextPart("I created task 1234.")])


def unreachable_url() -> str:
    return f"http://127.0.0.1:{free_port()}/mcp"


def fails_with(error: Exception) -> FunctionModel:
    def raise_error(_messages: list[ModelMessage], _info: AgentInfo) -> ModelResponse:
        raise error

    return FunctionModel(raise_error)


class TestHandleInput:
    @pytest.mark.asyncio
    async def test_returns_the_created_task_and_the_models_reply(self) -> None:
        server = create_server()
        agent = create_agent(server, CreateTaskModel().model)
        async with agent, connect(server) as observer:
            submission = await handle_input(agent, "Some text.")
            task = task_from_result(
                await observer.call_tool(
                    GET_TASK, get_task_arguments(submission.task_id)
                )
            )

        assert submission.reply == REPLY
        assert task.description == "Some text."

    @pytest.mark.asyncio
    async def test_raises_when_the_model_creates_no_task(self) -> None:
        server = create_server()
        agent = create_agent(server, FunctionModel(only_talks))

        async with agent:
            with pytest.raises(NoTaskCreatedError, match="did not create a task"):
                _ = await handle_input(agent, "Some text.")

    @pytest.mark.asyncio
    async def test_concurrent_submissions_each_get_their_own_task_id(self) -> None:
        server = create_server()
        both_prompted = asyncio.Barrier(2)

        async def rendezvous(_prompt: str) -> None:
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await both_prompted.wait()

        scripted = CreateTaskModel(rendezvous)
        agent = create_agent(server, scripted.model)
        async with agent, connect(server) as observer:
            first, second = await asyncio.gather(
                handle_input(agent, "First text."), handle_input(agent, "Second text.")
            )
            descriptions = [
                task_from_result(
                    await observer.call_tool(GET_TASK, get_task_arguments(sub.task_id))
                ).description
                for sub in (first, second)
            ]
        assert first.task_id != second.task_id
        assert descriptions == ["First text.", "Second text."]

    @pytest.mark.asyncio
    async def test_the_first_created_task_wins_when_the_model_creates_several(
        self,
    ) -> None:
        server = create_server()
        agent = create_agent(server, CreateTaskModel(calls=2).model)
        async with agent, connect(server) as observer:
            submission = await handle_input(agent, "Some text.")
            task = task_from_result(
                await observer.call_tool(
                    GET_TASK, get_task_arguments(submission.task_id)
                )
            )
        assert task.description == "Some text."

    @pytest.mark.asyncio
    async def test_raises_agent_unavailable_with_the_connect_error_as_cause(
        self,
    ) -> None:
        agent = create_agent(unreachable_url(), CreateTaskModel().model)
        with pytest.raises(AgentUnavailableError) as raised:
            _ = await handle_input(agent, "Some text.")
        assert raised.value.__cause__ is not None

    @pytest.mark.asyncio
    async def test_maps_a_bare_connect_error(self) -> None:
        error = httpx2.ConnectError("refused")
        agent = create_agent(create_server(), fails_with(error))
        with pytest.raises(AgentUnavailableError) as raised:
            _ = await handle_input(agent, "Some text.")
        assert raised.value.__cause__ is error

    @pytest.mark.asyncio
    async def test_maps_a_runtime_error_caused_by_a_connect_error(self) -> None:
        error = RuntimeError("Client failed to connect")
        error.__cause__ = httpx2.ConnectError("refused")
        agent = create_agent(create_server(), fails_with(error))
        with pytest.raises(AgentUnavailableError) as raised:
            _ = await handle_input(agent, "Some text.")
        assert raised.value.__cause__ is error

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(RuntimeError("broken"), id="runtime"),
            pytest.param(ValueError("bad"), id="value"),
            pytest.param(PROTOCOL_ERROR(-32000, "gone"), id="protocol"),
            pytest.param(
                httpx2.ReadTimeout("slow"),
                id="not-a-connect-error",
            ),
        ],
    )
    async def test_does_not_map_a_failure_that_is_not_a_connect_error(
        self, error: Exception
    ) -> None:
        agent = create_agent(create_server(), fails_with(error))
        with pytest.raises(type(error)) as raised:
            _ = await handle_input(agent, "Some text.")
        assert raised.value is error


class TestCreateAgent:
    @pytest.mark.asyncio
    async def test_offers_the_model_only_create_task_from_an_in_process_server(
        self,
    ) -> None:
        server = create_server()
        scripted = CreateTaskModel()
        agent = create_agent(server, scripted.model)

        async with agent:
            _ = await handle_input(agent, "Some text.")

        assert scripted.tool_names == [[CREATE_TASK], [CREATE_TASK]]

    @pytest.mark.filterwarnings("ignore:Found propagated context:RuntimeWarning")
    @pytest.mark.asyncio
    async def test_an_agent_built_from_a_url_sees_only_create_task(self) -> None:
        """Both ends share this process, so Logfire warns about its own context."""
        scripted = CreateTaskModel()
        async with RestartableMcpServer() as mcp:
            agent = create_agent(mcp.url, scripted.model)
            async with agent, open_client(mcp.url) as observer:
                submission = await handle_input(agent, "Some text.")
                task = task_from_result(
                    await observer.call_tool(
                        GET_TASK, get_task_arguments(submission.task_id)
                    )
                )
        assert scripted.tool_names == [[CREATE_TASK], [CREATE_TASK]]
        assert task.description == "Some text."
