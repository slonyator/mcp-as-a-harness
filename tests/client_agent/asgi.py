"""In-process HTTP access to the client app, with its lifespan running.

`ASGITransport` neither runs the lifespan nor hands its state to requests, so
these helpers do what an ASGI server does.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, MutableMapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final

import httpx2
from fastapi import FastAPI
from pydantic import TypeAdapter

from tests.conftest import EVENT_TIMEOUT

BASE_URL: Final = "http://client-agent"

type Scope = MutableMapping[str, object]
type Message = MutableMapping[str, object]
type Receive = Callable[[], Awaitable[Message]]
type Send = Callable[[Message], Awaitable[None]]
type ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]


_PAYLOAD: Final = TypeAdapter(dict[str, str])


async def _call(app: ASGIApp, scope: Scope, receive: Receive, send: Send) -> None:
    await app(scope, receive, send)


@dataclass(frozen=True, slots=True)
class Served:
    """A running app, reached through `http`."""

    http: httpx2.AsyncClient

    async def post_task(self, payload: dict[str, str]) -> httpx2.Response:
        """Send `payload` as the JSON body of POST /tasks."""
        return await self.http.post(
            "/tasks",
            content=_PAYLOAD.dump_json(payload),
            headers={"content-type": "application/json"},
        )


@asynccontextmanager
async def _lifespan(app: ASGIApp, state: dict[str, object]) -> AsyncGenerator[None]:
    """Drive the ASGI lifespan protocol; a failed startup raises its error."""
    inbox: asyncio.Queue[Message] = asyncio.Queue()
    outbox: asyncio.Queue[Message] = asyncio.Queue()
    scope: Scope = {"type": "lifespan", "asgi": {"version": "3.0"}, "state": state}
    running = asyncio.create_task(_call(app, scope, inbox.get, outbox.put))
    await inbox.put({"type": "lifespan.startup"})
    async with asyncio.timeout(EVENT_TIMEOUT):
        started = await outbox.get()
    if started["type"] != "lifespan.startup.complete":
        await running
    try:
        yield
    finally:
        await inbox.put({"type": "lifespan.shutdown"})
        async with asyncio.timeout(EVENT_TIMEOUT):
            await running


@asynccontextmanager
async def serving(app: FastAPI) -> AsyncGenerator[Served]:
    """Run the app's lifespan and yield access to the running app."""
    state: dict[str, object] = {}
    served: ASGIApp = app

    async def with_state(scope: Scope, receive: Receive, send: Send) -> None:
        request_scope: Scope = {**scope, "state": dict(state)}
        await served(request_scope, receive, send)

    async with _lifespan(served, state):
        transport = httpx2.ASGITransport(app=with_state)
        async with httpx2.AsyncClient(transport=transport, base_url=BASE_URL) as http:
            yield Served(http)
