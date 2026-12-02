import asyncio
from contextlib import aclosing

import pytest
from fastmcp.exceptions import ToolError

from mcp_harness.client_agent.connection import open_events_connection
from mcp_harness.client_agent.listener import CompletionResults, ListenerStoppedError
from mcp_harness.client_agent.tasks import McpTasks
from mcp_harness.contract import CREATE_TASK, create_task_arguments, task_from_result
from mcp_harness.mcp_server import create_server
from tests.conftest import EVENT_TIMEOUT, connect, tolerate_unclosed_push_stream
from tests.unit.client_agent.support import create_and_complete


class TestGet:
    @pytest.mark.asyncio
    async def test_returns_the_task_stored_on_the_server(self) -> None:
        server = create_server()
        async with (
            open_events_connection(lambda: connect(server), attempts=1) as events,
            connect(server) as worker,
        ):
            created = task_from_result(
                await worker.call_tool(CREATE_TASK, create_task_arguments("Text."))
            )
            fetched = await McpTasks(events, CompletionResults()).get(created.task_id)

        assert fetched == created

    @pytest.mark.asyncio
    async def test_raises_the_servers_answer_for_an_unknown_task(self) -> None:
        server = create_server()
        async with open_events_connection(
            lambda: connect(server), attempts=1
        ) as events:
            tasks = McpTasks(events, CompletionResults())

            with pytest.raises(ToolError, match="Unknown task_id: nope"):
                _ = await tasks.get("nope")


class TestCompletions:
    @pytest.mark.asyncio
    async def test_streams_the_tasks_the_listener_resolves(self) -> None:
        server = create_server()
        results = CompletionResults()
        with tolerate_unclosed_push_stream():
            async with (
                open_events_connection(lambda: connect(server), attempts=1) as events,
                connect(server) as worker,
            ):
                completions = await McpTasks(events, results).completions()
                done = await create_and_complete(worker, "Some text.")
                results.resolve(done.task_id, done)
                async with aclosing(completions), asyncio.timeout(EVENT_TIMEOUT):
                    received = await anext(completions, None)

        assert received == done

    @pytest.mark.asyncio
    async def test_raises_when_the_listener_already_stopped(self) -> None:
        server = create_server()
        results = CompletionResults()
        results.stop()
        async with open_events_connection(
            lambda: connect(server), attempts=1
        ) as events:
            with pytest.raises(ListenerStoppedError):
                _ = await McpTasks(events, results).completions()

    @pytest.mark.asyncio
    async def test_ends_the_stream_when_the_listener_stops(self) -> None:
        server = create_server()
        results = CompletionResults()
        with tolerate_unclosed_push_stream():
            async with open_events_connection(
                lambda: connect(server), attempts=1
            ) as events:
                completions = await McpTasks(events, results).completions()
                pending = asyncio.create_task(anext(completions, None))
                await asyncio.sleep(0)

                results.stop()

                async with aclosing(completions), asyncio.timeout(EVENT_TIMEOUT):
                    ended = await pending

        assert ended is None
