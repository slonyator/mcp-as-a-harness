"""In-process HTTP access to the client app, with its lifespan running.

`ASGITransport` neither runs the lifespan nor hands its state to requests, and
it buffers a whole response, which never ends for an event stream. These helpers
do what an ASGI server does in both cases.
"""

import asyncio
from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    Mapping,
    MutableMapping,
    Sequence,
)
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Final

import httpx2
from fastapi import FastAPI
from opentelemetry.propagate import inject
from pydantic import BaseModel, TypeAdapter

from mcp_harness.client_agent.completions import Completions
from tests.conftest import EVENT_TIMEOUT, tolerate_unclosed_push_stream

BASE_URL: Final = "http://client-agent"
type AsgiValue = (
    str
    | bytes
    | int
    | bool
    | Sequence[AsgiValue]
    | Mapping[str, AsgiValue]
    | Completions
    | None
)
type Scope = MutableMapping[str, AsgiValue]
type Message = MutableMapping[str, AsgiValue]
type Receive = Callable[[], Awaitable[Message]]
type Send = Callable[[Message], Awaitable[None]]
type ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]


class ResponseStart(BaseModel):
    status: int
    headers: list[tuple[bytes, bytes]]


class ResponseBody(BaseModel):
    body: bytes
    more_body: bool = False


PAYLOAD: Final = TypeAdapter(dict[str, str])
START: Final = TypeAdapter(ResponseStart)
BODY: Final = TypeAdapter(ResponseBody)


@dataclass(slots=True)
class EventStream:
    """An open Server-Sent Events response."""

    status: int
    headers: dict[bytes, bytes]
    _sent: asyncio.Queue[Message]
    _response: asyncio.Task[None]
    _buffer: str = ""

    async def next_event(self) -> dict[str, str]:
        """Wait for the next event and return its fields."""
        async with asyncio.timeout(EVENT_TIMEOUT):
            while "\n\n" not in self._buffer:
                chunk = BODY.validate_python(await self._sent.get())
                self._buffer += chunk.body.decode()
        block, _, self._buffer = self._buffer.partition("\n\n")
        fields = (line.partition(": ") for line in block.split("\n"))
        return {name: value for name, _, value in fields}

    async def rest(self) -> str:
        """Wait for the server to end the request and return the unread text."""
        more = True
        async with asyncio.timeout(EVENT_TIMEOUT):
            while more:
                chunk = BODY.validate_python(await self._sent.get())
                self._buffer += chunk.body.decode()
                more = chunk.more_body
            await self._response
        unread, self._buffer = (self._buffer, "")
        return unread


def get_scope(path: str) -> Scope:
    carrier: dict[str, str] = {}
    inject(carrier)
    headers = [(name.encode(), value.encode()) for name, value in carrier.items()]
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": headers,
        "client": ("127.0.0.1", 123),
        "server": ("client-agent", 80),
    }


async def call(app: ASGIApp, scope: Scope, receive: Receive, send: Send) -> None:
    await app(scope, receive, send)


@dataclass(frozen=True, slots=True)
class Served:
    """A running app: plain requests through `http`, streams through `events`."""

    http: httpx2.AsyncClient
    app: ASGIApp
    state: dict[str, AsgiValue]

    async def post_task(self, payload: dict[str, str]) -> httpx2.Response:
        """Send `payload` as the JSON body of POST /tasks."""
        return await self.http.post(
            "/tasks",
            content=PAYLOAD.dump_json(payload),
            headers={"content-type": "application/json"},
        )

    @asynccontextmanager
    async def events(self, *, graceful: bool = False) -> AsyncGenerator[EventStream]:
        """Connect to GET /events and disconnect on exit.

        With `graceful`, the server ends the stream as its shutdown does, so
        the request finishes without a client disconnect, which FastAPI
        records as an error. It closes every open stream and any opened later,
        so it is for the last stream of a test.
        """
        sent: asyncio.Queue[Message] = asyncio.Queue()
        requests: list[Message] = [{"type": "http.request", "body": b""}]
        disconnected = asyncio.Event()

        async def receive() -> Message:
            if requests:
                return requests.pop()
            _ = await disconnected.wait()
            return {"type": "http.disconnect"}

        response = asyncio.create_task(
            call(self.app, get_scope("/events"), receive, sent.put)
        )
        try:
            async with asyncio.timeout(EVENT_TIMEOUT):
                start = START.validate_python(await sent.get())
            yield EventStream(start.status, dict(start.headers), sent, response)
        finally:
            completions = self.state.get("completions")
            if graceful and isinstance(completions, Completions):
                completions.close()
                async with asyncio.timeout(EVENT_TIMEOUT):
                    await response
            disconnected.set()
            async with asyncio.timeout(EVENT_TIMEOUT):
                await response


@asynccontextmanager
async def lifespan(app: ASGIApp, state: dict[str, AsgiValue]) -> AsyncGenerator[None]:
    """Drive the ASGI lifespan protocol; a failed startup raises its error."""
    inbox: asyncio.Queue[Message] = asyncio.Queue()
    outbox: asyncio.Queue[Message] = asyncio.Queue()
    scope: Scope = {"type": "lifespan", "asgi": {"version": "3.0"}, "state": state}
    running = asyncio.create_task(call(app, scope, inbox.get, outbox.put))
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


async def propagate_context(request: httpx2.Request) -> None:
    """Send the caller's trace context so the app's request span joins its trace."""
    inject(request.headers)


@asynccontextmanager
async def serving(app: FastAPI) -> AsyncGenerator[Served]:
    """Run the app's lifespan and yield access to the running app.

    The lifespan's completion listener holds a push stream in every app.
    """
    state: dict[str, AsgiValue] = {}
    served: ASGIApp = app

    async def with_state(scope: Scope, receive: Receive, send: Send) -> None:
        request_scope: Scope = {**scope, "state": dict(state)}
        await served(request_scope, receive, send)

    with tolerate_unclosed_push_stream():
        async with lifespan(served, state):
            transport = httpx2.ASGITransport(app=with_state)
            async with httpx2.AsyncClient(
                transport=transport,
                base_url=BASE_URL,
                event_hooks={"request": [propagate_context]},
            ) as http:
                yield Served(http, with_state, state)
