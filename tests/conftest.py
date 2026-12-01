"""Shared in-memory MCP helpers and fixtures for every test package."""

import asyncio
import gc
import warnings
from collections.abc import AsyncGenerator, Generator
from contextlib import aclosing, asynccontextmanager, contextmanager
from typing import final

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


@final
class _Tolerance:
    """Reference-counted owner of the process-global warnings filter."""

    def __init__(self) -> None:
        self.users: int = 0
        self.scope: warnings.catch_warnings[None] = warnings.catch_warnings()


type InMemoryClient = Client[FastMCPTransport]

EVENT_TIMEOUT = 5.0
_ACTIVATION_POLLS = 500
_ACTIVATION_POLL_SECONDS = 0.01
_UNCLOSED_STREAM = r"Unclosed <MemoryObjectReceiveStream at "
_tolerance = _Tolerance()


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


@contextmanager
def tolerate_unclosed_push_stream() -> Generator[None]:
    """Ignore the push-stream ResourceWarning; reentrant across tasks.

    The first scope in installs the filter and the last one out restores it,
    so overlapping or out-of-order scopes in different tasks stay protected.
    The last one out also collects garbage, so a stream kept alive by a
    reference cycle warns while the filter is still in place.
    """
    if _tolerance.users == 0:
        _tolerance.scope = warnings.catch_warnings()
        _tolerance.scope.__enter__()
        # fastmcp-events 4.2.6 never closes a push stream's receive side.
        warnings.filterwarnings("ignore", _UNCLOSED_STREAM, ResourceWarning)
    _tolerance.users += 1
    try:
        yield
    finally:
        _tolerance.users -= 1
        if _tolerance.users == 0:
            _ = gc.collect()
            _tolerance.scope.__exit__(None, None, None)


async def collect(subscription: EventSubscription, count: int) -> list[EventOccurrence]:
    """Receive exactly `count` occurrences, then end the subscription."""
    received: list[EventOccurrence] = []
    with tolerate_unclosed_push_stream():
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
