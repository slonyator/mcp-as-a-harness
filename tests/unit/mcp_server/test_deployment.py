"""The HTTP app the MCP server is deployed as."""

import asyncio
import json
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from typing import cast, final

import httpx2
import pytest
from fastmcp import FastMCP
from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from pydantic import JsonValue, TypeAdapter
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.types import Message as StarletteMessage
from starlette.types import Receive, Scope, Send

from mcp_harness import telemetry
from mcp_harness.mcp_server import Instance
from mcp_harness.mcp_server.deployment import STOPPING_KEY, Deployment
from tests.conftest import EVENT_TIMEOUT
from tests.spans import finished, logs
from tests.support.asgi import ASGIApp, Message


def service() -> telemetry.Service:
    return telemetry.Service("mcp-server", distributed_tracing=True)


async def probe(app: ASGIApp) -> httpx2.Response:
    transport = httpx2.ASGITransport(app=app)
    async with httpx2.AsyncClient(
        transport=transport, base_url="http://mcp", timeout=EVENT_TIMEOUT
    ) as http:
        return await http.get("/health")


async def stop_flushing_first(
    app: ASGIApp, monkeypatch: pytest.MonkeyPatch
) -> tuple[list[Message], list[Message]]:
    loop = asyncio.get_running_loop()
    flushing = asyncio.Event()
    release = threading.Event()
    forwarded: list[Message] = []

    def force_flush() -> bool:
        _ = loop.call_soon_threadsafe(flushing.set)
        return release.wait(EVENT_TIMEOUT)

    incoming: asyncio.Queue[Message] = asyncio.Queue()
    started = asyncio.Event()

    async def send(message: Message) -> None:
        forwarded.append(message)
        if message["type"] == "lifespan.startup.complete":
            started.set()

    monkeypatch.setattr("logfire.force_flush", force_flush)
    running = asyncio.ensure_future(app({"type": "lifespan"}, incoming.get, send))
    await incoming.put({"type": "lifespan.startup"})
    async with asyncio.timeout(EVENT_TIMEOUT):
        _ = await started.wait()
    await incoming.put({"type": "lifespan.shutdown"})
    try:
        async with asyncio.timeout(EVENT_TIMEOUT):
            _ = await flushing.wait()
        before_release = forwarded.copy()
    finally:
        release.set()
        with suppress(RuntimeError):
            await asyncio.wait_for(running, EVENT_TIMEOUT)
    return before_release, forwarded


def layered(server: FastMCP[None]) -> Starlette:
    return server.http_app(
        path=Deployment.PATH, middleware=Deployment.middleware(service())
    )


def own_attributes(record: ReadableSpan) -> list[str]:
    return [
        name
        for name in dict(record.attributes or {})
        if not name.startswith(("code.", "logfire."))
    ]


@final
class ClosingOnStop:
    def __init__(
        self,
        *,
        answers: bool,
        text: str = "",
        split_at: int | None = None,
        in_final: bool = False,
        cut_off: bool = False,
    ) -> None:
        self.answers = answers
        self.text = text
        self.split_at = split_at
        self.in_final = in_final
        self.cut_off = cut_off

    def parts(self) -> list[bytes]:
        progress: dict[str, JsonValue] = {"jsonrpc": "2.0", "method": "progress"}
        messages = [progress]
        if self.answers:
            result: dict[str, JsonValue] = {
                "content": [{"type": "text", "text": self.text}]
            }
            messages.append({"jsonrpc": "2.0", "id": 7, "result": result})
        parts: list[bytes] = []
        for position, message in enumerate(messages):
            encoded = json.dumps(message, ensure_ascii=False)
            data = f"event: message\r\ndata: {encoded}\r\n\r\n".encode()
            is_last = position == len(messages) - 1
            if is_last and self.cut_off:
                data = data[:-10]
            cut = len(data) if self.split_at is None else self.split_at
            if is_last and self.in_final and self.split_at is None:
                cut = 0
            parts.extend((data[:cut], data[cut:]))
        return parts

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        _ = await receive()
        head: Message = {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"text/event-stream")],
        }
        await send(head)
        stopping = cast("asyncio.Event", scope[STOPPING_KEY])
        stopping.set()
        parts = self.parts()
        final_body = parts.pop() if self.in_final else b""
        for part in parts:
            chunk: StarletteMessage = {
                "type": "http.response.body",
                "body": part,
                "more_body": True,
            }
            await send(chunk)
        last: StarletteMessage = {
            "type": "http.response.body",
            "body": final_body,
            "more_body": False,
        }
        await send(last)


async def call_closed_by_a_stop(
    *,
    answers: bool,
    method: str = "tools/call",
    text: str = "",
    split_at: int | None = None,
    in_final: bool = False,
    cut_off: bool = False,
) -> bytes:
    closing = ClosingOnStop(
        answers=answers,
        text=text,
        split_at=split_at,
        in_final=in_final,
        cut_off=cut_off,
    )
    app = Starlette(
        routes=[Route(Deployment.PATH, closing, methods=["POST"])],
        middleware=Deployment.middleware(service()),
    )
    request: dict[str, JsonValue] = {
        "jsonrpc": "2.0",
        "id": 7,
        "method": method,
        "params": {},
    }
    body = json.dumps(request).encode()
    headers: list[tuple[bytes, bytes]] = [(b"content-type", b"application/json")]
    scope: Scope = {
        "type": "http",
        "method": "POST",
        "path": Deployment.PATH,
        "raw_path": Deployment.PATH.encode(),
        "query_string": b"",
        "headers": headers,
        "http_version": "1.1",
        "scheme": "http",
        "server": ("mcp", 80),
        "client": ("c", 1),
    }
    first: StarletteMessage = {"type": "http.request", "body": body}
    incoming: list[StarletteMessage] = [first]
    sent: list[bytes] = []

    async def receive() -> StarletteMessage:
        return incoming.pop(0)

    async def send(message: StarletteMessage) -> None:
        sent.append(cast("bytes", message.get("body", b"")))

    await app(scope, receive, send)
    return b"".join(sent)


class TestMiddleware:
    @pytest.mark.asyncio
    async def test_answers_a_call_whose_event_response_a_stop_closed_first(
        self,
    ) -> None:
        body = await call_closed_by_a_stop(answers=False)
        [_, event] = [
            line.removeprefix("data:").strip()
            for line in body.decode().splitlines()
            if line.startswith("data:")
        ]
        message = TypeAdapter(dict[str, JsonValue]).validate_json(event)
        assert message == {
            "jsonrpc": "2.0",
            "id": 7,
            "result": {
                "content": [{"type": "text", "text": "the server is stopping"}],
                "isError": True,
            },
        }

    @pytest.mark.asyncio
    async def test_adds_nothing_to_a_call_that_the_response_answered(self) -> None:
        body = await call_closed_by_a_stop(answers=True)
        assert body.decode().count("data:") == 2
        assert "isError" not in body.decode()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("text", ["a\u2028b", "a\u2029b\x85c\x0bd\x0ce\x1cf"])
    async def test_adds_nothing_to_a_call_answered_with_a_unicode_line_separator(
        self, text: str
    ) -> None:
        body = await call_closed_by_a_stop(answers=True, text=text)
        assert body.decode().count("data:") == 2
        assert "isError" not in body.decode()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("split_at", [20, 55, 61, 62])
    async def test_adds_nothing_to_a_call_whose_answer_arrives_in_two_chunks(
        self, split_at: int
    ) -> None:
        body = await call_closed_by_a_stop(answers=True, text="é€", split_at=split_at)
        assert body.decode().count("data:") == 2
        assert "isError" not in body.decode()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("split_at", [None, 20, 55, 62])
    async def test_adds_nothing_to_a_call_answered_in_the_final_message(
        self, split_at: int | None
    ) -> None:
        body = await call_closed_by_a_stop(
            answers=True, text="é€", split_at=split_at, in_final=True
        )
        assert body.decode().count('"id": 7') == 1
        assert "isError" not in body.decode()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("split_at", [None, 20])
    async def test_answers_a_call_whose_final_message_is_no_answer(
        self, split_at: int | None
    ) -> None:
        body = await call_closed_by_a_stop(
            answers=False, split_at=split_at, in_final=True
        )
        assert body.decode().count('"id": 7') == 1
        assert body.decode().count("isError") == 1
        assert body.decode().endswith("\r\n\r\n")

    @pytest.mark.asyncio
    async def test_starts_its_answer_on_a_line_of_its_own_after_a_cut_off_final_message(
        self,
    ) -> None:
        body = await call_closed_by_a_stop(answers=False, in_final=True, cut_off=True)
        lines = body.decode().split("\r\n")
        answers = [
            line for line in lines if line.startswith("data:") and "isError" in line
        ]
        assert len(answers) == 1
        assert body.decode().count('"id": 7') == 1

    @pytest.mark.asyncio
    async def test_adds_nothing_to_a_request_that_is_no_call(self) -> None:
        body = await call_closed_by_a_stop(answers=False, method="tools/list")
        assert body.decode().count("data:") == 1

    @pytest.mark.asyncio
    async def test_answers_a_health_probe_itself(self, capfire: CaptureLogfire) -> None:
        answer = await probe(layered(Instance.create()))
        assert answer.status_code == httpx2.codes.OK
        assert answer.headers["content-type"] == "application/json"
        assert answer.content == b'{"status":"ok"}'
        assert [
            span.name for span in finished(capfire, "") if "health" in span.name
        ] == []

    @pytest.mark.asyncio
    async def test_flushes_telemetry_before_the_shutdown_acknowledgment(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        app = layered(Instance.create())
        before, forwarded = await stop_flushing_first(app, monkeypatch)
        assert [message["type"] for message in before] == ["lifespan.startup.complete"]
        assert forwarded[-1]["type"] == "lifespan.shutdown.complete"
        [stop] = logs(capfire, "MCP server stopped")
        assert (stop.attributes or {})["logfire.level_num"] == 9
        assert own_attributes(stop) == []

    @pytest.mark.asyncio
    async def test_flushes_before_acknowledging_a_failed_shutdown(
        self, monkeypatch: pytest.MonkeyPatch, capfire: CaptureLogfire
    ) -> None:
        @asynccontextmanager
        async def failing(_server: FastMCP[None]) -> AsyncGenerator[None]:
            yield
            msg = "teardown-marker"
            raise RuntimeError(msg)

        app = layered(FastMCP("failing", lifespan=failing))
        before, forwarded = await stop_flushing_first(app, monkeypatch)
        assert [message["type"] for message in before] == ["lifespan.startup.complete"]
        assert forwarded[-1]["type"] == "lifespan.shutdown.failed"
        [stop] = logs(capfire, "MCP server shutdown failed")
        assert (stop.attributes or {})["logfire.level_num"] == 13
        assert own_attributes(stop) == []
        assert [
            span.name
            for span in finished(capfire, "")
            if "teardown-marker" in f"{span.name} {dict(span.attributes or {})}"
        ] == []
