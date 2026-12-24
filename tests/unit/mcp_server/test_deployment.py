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
from mcp_types import jsonrpc_message_adapter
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
        cut_off: int = 0,
        stops: bool = True,
        content_type: bytes = b"text/event-stream",
    ) -> None:
        self.stops = stops
        self.answers = answers
        self.text = text
        self.split_at = split_at
        self.in_final = in_final
        self.cut_off = cut_off
        self.content_type = content_type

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
                data = data[: len(data) - self.cut_off]
            cut = len(data) if self.split_at is None else self.split_at
            if is_last and self.in_final and self.split_at is None:
                cut = 0
            parts.extend((data[:cut], data[cut:]))
        return parts

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        while cast("bool", (await receive()).get("more_body", False)):
            pass
        head: Message = {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", self.content_type)],
        }
        await send(head)
        stopping = cast("asyncio.Event", scope[STOPPING_KEY])
        if self.stops:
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


def parsed_by_the_client(body: bytes) -> list[dict[str, JsonValue]]:
    response = httpx2.Response(
        200,
        headers={"content-type": "text/event-stream"},
        content=body,
        request=httpx2.Request("POST", "http://mcp/mcp"),
    )
    messages: list[dict[str, JsonValue]] = []
    for event in httpx2.EventSource(response):
        _ = jsonrpc_message_adapter.validate_json(event.data, by_name=False)
        messages.append(TypeAdapter(dict[str, JsonValue]).validate_json(event.data))
    return messages


def answers_to_the_call(body: bytes) -> list[dict[str, JsonValue]]:
    return [m for m in parsed_by_the_client(body) if "result" in m or "error" in m]


async def call_closed_by_a_stop(
    *,
    answers: bool,
    method: str = "tools/call",
    text: str = "",
    split_at: int | None = None,
    in_final: bool = False,
    cut_off: int = 0,
    stops: bool = True,
    content_type: bytes = b"text/event-stream",
    request_chunks: int = 1,
    request_body: bytes | None = None,
) -> bytes:
    closing = ClosingOnStop(
        answers=answers,
        text=text,
        split_at=split_at,
        in_final=in_final,
        cut_off=cut_off,
        stops=stops,
        content_type=content_type,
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
    body = json.dumps(request).encode() if request_body is None else request_body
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
    size = -(-len(body) // request_chunks)
    pieces = [body[at : at + size] for at in range(0, len(body), size)]
    incoming: list[StarletteMessage] = []
    for position, piece in enumerate(pieces):
        part: StarletteMessage = {
            "type": "http.request",
            "body": piece,
            "more_body": position < len(pieces) - 1,
        }
        incoming.append(part)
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
    @pytest.mark.parametrize("split_at", [20, 55, 61, 62, 63, 64, 65])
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
    @pytest.mark.parametrize("in_final", [False, True])
    @pytest.mark.parametrize("cut_off", [10, 40])
    async def test_leaves_the_client_one_parsable_answer_after_a_cut_off_message(
        self, *, in_final: bool, cut_off: int
    ) -> None:
        body = await call_closed_by_a_stop(
            answers=False, in_final=in_final, cut_off=cut_off
        )
        messages = parsed_by_the_client(body)
        assert answers_to_the_call(body) == [
            {
                "jsonrpc": "2.0",
                "id": 7,
                "result": {
                    "content": [{"type": "text", "text": "the server is stopping"}],
                    "isError": True,
                },
            }
        ]
        assert len(messages) == 1
        assert body.endswith(b"\r\n\r\n")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("in_final", [False, True])
    @pytest.mark.parametrize("cut_off", [10, 40, 58])
    async def test_sends_no_byte_of_an_unfinished_event_before_the_answer_to_the_stop(
        self, *, in_final: bool, cut_off: int
    ) -> None:
        body = await call_closed_by_a_stop(
            answers=False, in_final=in_final, cut_off=cut_off
        )
        assert body.count(b"event: message") == 1
        assert body.startswith(b"event: message\r\ndata: {")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("in_final", [False, True])
    async def test_delivers_every_byte_of_an_unterminated_answer_when_no_stop_is_set(
        self, *, in_final: bool
    ) -> None:
        closing = ClosingOnStop(answers=True, text="é€", cut_off=4, stops=False)
        body = await call_closed_by_a_stop(
            answers=True, text="é€", in_final=in_final, cut_off=4, stops=False
        )
        assert body == b"".join(closing.parts())
        assert not body.endswith(b"\r\n\r\n")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("in_final", [False, True])
    @pytest.mark.parametrize("cut_off", [1, 2, 3, 4, 5, 10])
    async def test_answers_a_stop_that_cut_the_answering_event_before_its_blank_line(
        self, *, in_final: bool, cut_off: int
    ) -> None:
        body = await call_closed_by_a_stop(
            answers=True, text="é€", in_final=in_final, cut_off=cut_off
        )
        [answer] = answers_to_the_call(body)
        assert answer["id"] == 7

    @pytest.mark.asyncio
    @pytest.mark.parametrize("answers", [False, True])
    async def test_passes_a_response_that_is_no_event_stream_untouched(
        self, *, answers: bool
    ) -> None:
        closing = ClosingOnStop(answers=answers, cut_off=10)
        body = await call_closed_by_a_stop(
            answers=answers, cut_off=10, content_type=b"application/json"
        )
        assert body == b"".join(closing.parts())

    @pytest.mark.asyncio
    @pytest.mark.parametrize("request_chunks", [2, 5])
    async def test_answers_a_call_whose_request_body_arrives_in_pieces(
        self, request_chunks: int
    ) -> None:
        body = await call_closed_by_a_stop(answers=False, request_chunks=request_chunks)
        assert [m["id"] for m in answers_to_the_call(body)] == [7]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("request_body", [b"[]", b"not json"])
    async def test_adds_nothing_to_a_request_that_is_no_json_object(
        self, request_body: bytes
    ) -> None:
        body = await call_closed_by_a_stop(answers=False, request_body=request_body)
        assert body.decode().count("data:") == 1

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
