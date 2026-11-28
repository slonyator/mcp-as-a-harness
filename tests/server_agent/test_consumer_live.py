"""The consumer against a real push subscription on an in-memory server."""

import asyncio

import pytest
from fastmcp import Client
from fastmcp.client.transports import FastMCPTransport
from fastmcp.skills import SkillsClientExtension
from fastmcp_events import EventsClientExtension

from mcp_harness.contract import (
    CREATE_TASK,
    TASK_COMPLETED,
    create_task_arguments,
    task_from_result,
)
from mcp_harness.mcp_server import create_server
from mcp_harness.server_agent.consumer import consume
from tests.conftest import EVENT_TIMEOUT, listen, tolerate_unclosed_push_stream
from tests.server_agent.helpers import RecordingModel

pytestmark = pytest.mark.asyncio


async def test_consumer_processes_live_events() -> None:
    model = RecordingModel()
    ready = asyncio.Event()
    extensions = [EventsClientExtension(), SkillsClientExtension()]
    client = Client(FastMCPTransport(create_server()), extensions=extensions)
    with tolerate_unclosed_push_stream():
        async with client:
            consumer = asyncio.create_task(consume(client, model.agent(), ready=ready))
            async with asyncio.timeout(EVENT_TIMEOUT):
                _ = await ready.wait()
            completed = await listen(client, TASK_COMPLETED)
            task = task_from_result(
                await client.call_tool(CREATE_TASK, create_task_arguments("Live text."))
            )
            [occurrence] = await asyncio.wait_for(completed, EVENT_TIMEOUT)
            _ = consumer.cancel()
            with pytest.raises(asyncio.CancelledError):
                await consumer
    assert occurrence.event_id == task.task_id
    assert model.prompts == ["Live text."]
