"""Shared in-memory MCP helpers and fixtures for every test package."""

import asyncio
import warnings
from collections.abc import AsyncGenerator
from contextlib import aclosing, asynccontextmanager

import pytest
from fastmcp import Client, FastMCP
from fastmcp.client.transports import FastMCPTransport
from fastmcp_events import (
    EventOccurrence,
    EventsClientExtension,
    EventSubscription,
)
from logfire.testing import CaptureLogfire
from pydantic_ai import models

from mcp_harness.contract import subscribe

type InMemoryClient = Client[FastMCPTransport]

EVENT_TIMEOUT = 5.0
_ACTIVATION_POLLS = 500
_ACTIVATION_POLL_SECONDS = 0.01
_UNCLOSED_STREAM = r"Unclosed <MemoryObjectReceiveStream at "


@pytest.fixture(autouse=True)
def _isolate(capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch) -> None:
    """Block real model requests and capture Logfire in memory for every test."""
    monkeypatch.setattr(models, "ALLOW_MODEL_REQUESTS", False)
    _ = capfire


@asynccontextmanager
async def connect(server: FastMCP[None]) -> AsyncGenerator[InMemoryClient]:
    """Connect an in-memory client with the Events extension to `server`."""
    extensions = [EventsClientExtension()]
    client = Client(FastMCPTransport(server), extensions=extensions)
    async with client:
        yield client


async def wait_until_active(subscription: EventSubscription) -> None:
    """Wait until the server has opened the stream and sent its start cursor."""
    for _ in range(_ACTIVATION_POLLS):
        if subscription.cursor is not None:
            return
        await asyncio.sleep(_ACTIVATION_POLL_SECONDS)
    msg = f"subscription to {subscription.name} never became active"
    raise AssertionError(msg)


async def collect(subscription: EventSubscription, count: int) -> list[EventOccurrence]:
    """Receive exactly `count` occurrences, then end the subscription."""
    received: list[EventOccurrence] = []
    with warnings.catch_warnings():
        # fastmcp-events 4.2.6 never closes a push stream's receive side.
        warnings.filterwarnings("ignore", _UNCLOSED_STREAM, ResourceWarning)
        async with aclosing(aiter(subscription)) as occurrences:
            while len(received) < count:
                received.append(await anext(occurrences))
    return received


async def listen(
    client: InMemoryClient, event_type: str, count: int = 1
) -> asyncio.Task[list[EventOccurrence]]:
    """Subscribe with push delivery and return once the stream is active."""
    subscription = subscribe(client, event_type)
    received = asyncio.create_task(collect(subscription, count))
    await wait_until_active(subscription)
    return received
