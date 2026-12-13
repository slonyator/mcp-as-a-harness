"""Real service shutdown with finished telemetry held in an offline batch."""

import asyncio
import os
import signal
import sys
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Final, TextIO, cast, override

import httpx2
import logfire
import pytest
from fastmcp_events import EventsClientExtension
from logfire.testing import CaptureLogfire
from mcp.types import INVALID_PARAMS
from opentelemetry.sdk.trace import ReadableSpan, SpanProcessor
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    SpanExporter,
    SpanExportResult,
)
from pydantic_ai import models
from pydantic_ai.messages import ModelMessage, ModelResponse
from pydantic_ai.models.function import AgentInfo, FunctionModel

import mcp_harness
from mcp_harness import telemetry
from mcp_harness.client import __main__ as client_entry
from mcp_harness.contract import TASK_CREATED, Session
from mcp_harness.contract.connection import MCP_ERROR
from mcp_harness.mcp_server import __main__ as mcp_entry
from mcp_harness.server_agent import __main__ as agent_entry
from mcp_harness.server_agent.tasks import Agent as TaskAgent
from tests.e2e.stack import free_port
from tests.spans import error_records, is_error
from tests.support.tasks import known_by_id, start_task

STOP_SECONDS: Final = 7.0
READY_SECONDS: Final = 10.0
EXPORT: Final = "EXPORTED "
FLUSHED: Final = "Telemetry flush completed"


def emit(line: str) -> None:
    output = cast("TextIO", sys.stdout)
    _ = output.write(f"{line}\n")
    output.flush()


class Exporter(SpanExporter):
    @override
    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        for span in spans:
            attrs = span.attributes or {}
            if attrs.get("logfire.span_type") != "pending_span":
                fields = (
                    f"{EXPORT}{span.name}",
                    span.kind.name,
                    str(is_error(span)),
                    str(attrs.get("logfire.level_num")),
                    str(attrs.get("task_id")),
                    str(attrs.get("rpc.response.status_code")),
                )
                emit(" | ".join(fields))
        return SpanExportResult.SUCCESS


class Markers(SpanProcessor):
    @override
    def on_end(self, span: ReadableSpan) -> None:
        if (span.attributes or {}).get("logfire.span_type") != "pending_span":
            emit(f"FINISHED {span.kind.name} {span.name}")


def configure_offline(
    service_name: str, *, distributed_tracing: bool | None = None
) -> None:
    _ = logfire.configure(
        service_name=service_name,
        send_to_logfire=False,
        console=False,
        distributed_tracing=distributed_tracing,
        additional_span_processors=[
            BatchSpanProcessor(Exporter(), schedule_delay_millis=600_000),
            Markers(),
        ],
    )


def run_child(service: str, port: int) -> None:
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(models, "ALLOW_MODEL_REQUESTS", False)
        patch.setattr(telemetry, "configure", configure_offline)
        if service == "mcp":
            patch.setattr(mcp_entry, "PORT", port)
            mcp_entry.main()
        elif service == "client":
            client_entry.main()
        else:

            async def hold_model(
                _messages: list[ModelMessage], _info: AgentInfo
            ) -> ModelResponse:
                emit("MODEL HELD")
                await asyncio.Future()
                raise RuntimeError("the held model resumed")

            def held_agent(_model: str) -> TaskAgent:
                return TaskAgent(FunctionModel(hold_model))

            patch.setattr(agent_entry, "Agent", held_agent)
            agent_entry.main()


@asynccontextmanager
async def service_process(
    service: str, port: int, *, mcp_url: str = ""
) -> AsyncGenerator[asyncio.subprocess.Process]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        __name__,
        service,
        str(port),
        env={
            **os.environ,
            "PYTHONPATH": str(Path(mcp_harness.__file__).parent.parent),
            "MCP_HARNESS_MODEL": "test",
            "MCP_HARNESS_HOST": "127.0.0.1",
            "MCP_HARNESS_MCP_URL": mcp_url,
            "MCP_HARNESS_CLIENT_HOST": "127.0.0.1",
            "MCP_HARNESS_CLIENT_PORT": str(port),
            "MCP_HARNESS_RESULT_TIMEOUT_SECONDS": "60",
            "FASTMCP_CHECK_FOR_UPDATES": "off",
            "LOGFIRE_SEND_TO_LOGFIRE": "false",
        },
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        marker = "Uvicorn running" if service in ("mcp", "client") else "subscribed to"
        await wait_for_line(process, marker)
        yield process
    finally:
        if process.returncode is None:
            process.kill()
            _ = await stopped(process)


async def wait_for_line(process: asyncio.subprocess.Process, marker: str) -> None:
    stream = process.stdout
    assert stream is not None
    seen: list[str] = []
    async with asyncio.timeout(READY_SECONDS):
        while line := await stream.readline():
            seen.append(line.decode().strip())
            if marker in seen[-1]:
                return
    pytest.fail(f"Process exited before {marker!r}: {seen!r}")


async def stopped(process: asyncio.subprocess.Process) -> list[str]:
    stream = process.stdout
    assert stream is not None
    async with asyncio.timeout(STOP_SECONDS):
        output = await stream.read()
        _ = await process.wait()
    return output.decode().splitlines()


def exported_before_flush(lines: list[str]) -> list[str]:
    assert lines.count(FLUSHED) == 1, lines
    index = lines.index(FLUSHED)
    return [line for line in lines[:index] if line.startswith(EXPORT)]


@pytest.mark.asyncio
@pytest.mark.filterwarnings(
    "ignore:Unclosed <MemoryObjectReceiveStream:ResourceWarning"
)
async def test_mcp_server_flushes_after_closing_an_open_event_stream(
    capfire: CaptureLogfire,
) -> None:
    port = free_port()
    url = f"http://127.0.0.1:{port}/mcp"
    async with (
        service_process("mcp", port) as process,
        asyncio.timeout(READY_SECONDS),
        Session(
            lambda: Session.http(url, EventsClientExtension()), attempts=1
        ) as session,
        Session.http(url) as client,
    ):
        with (
            telemetry.ExpectedOutcomes(
                (telemetry.Outcome(method="tasks/get", code="-32602"),)
            ),
            pytest.raises(MCP_ERROR) as unknown,
        ):
            _ = await known_by_id(client, "unknown-on-stop").status()
        feed = await session.follow(TASK_CREATED, on_loss="resume")
        events = feed.__aiter__()
        receiver = asyncio.create_task(anext(events))
        await feed.wait_active()
        task = await start_task(client)
        received = await asyncio.wait_for(receiver, READY_SECONDS)
        receiver = asyncio.create_task(anext(events))
        status = await task.status()
        process.send_signal(signal.SIGTERM)
        assert not receiver.done()
        _ = receiver.cancel()
        with pytest.raises(asyncio.CancelledError):
            await receiver
        lines = await stopped(process)
    assert error_records(capfire) == []
    assert unknown.value.error.code == INVALID_PARAMS
    assert unknown.value.error.message == "Task unknown-on-stop not found"
    assert received.event_id == task.task_id
    assert status.status == "working"
    assert process.returncode == -signal.SIGTERM
    records = exported_before_flush(lines)
    assert any(
        line.startswith("EXPORTED tasks/get | SERVER | False | 13 | ")
        and line.endswith(" | -32602")
        for line in records
    )
    assert any(
        line.startswith("EXPORTED task created {task_id} | ")
        and f" | {task.task_id} | " in line
        for line in records
    )
    assert any(
        line.startswith("EXPORTED events/stream | SERVER | False | ")
        for line in records
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
async def test_client_flushes_after_ending_open_sse(signum: signal.Signals) -> None:
    mcp_port, port = free_port(), free_port()
    async with (
        service_process("mcp", mcp_port),
        service_process(
            "client", port, mcp_url=f"http://127.0.0.1:{mcp_port}/mcp"
        ) as process,
        httpx2.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", trust_env=False
        ) as http,
        http.stream("GET", "/events") as response,
    ):
        process.send_signal(signum)
        async with asyncio.timeout(STOP_SECONDS):
            remaining = [line async for line in response.aiter_lines()]
        lines = await stopped(process)
    assert response.status_code == 200
    assert remaining == []
    assert process.returncode == 0
    records = exported_before_flush(lines)
    assert (
        sum(
            line.startswith("EXPORTED GET /events | SERVER | False | ")
            for line in records
        )
        == 1
    )


if __name__ == "__main__":
    run_child(sys.argv[1], int(sys.argv[2]))


@pytest.mark.asyncio
@pytest.mark.filterwarnings(
    "ignore:Unclosed <MemoryObjectReceiveStream:ResourceWarning"
)
async def test_event_agent_cancels_a_held_model_and_flushes_clean_spans(
    capfire: CaptureLogfire,
) -> None:
    port = free_port()
    url = f"http://127.0.0.1:{port}/mcp"
    async with (
        service_process("mcp", port) as server,
        service_process("agent", 0, mcp_url=url) as agent,
        Session(
            lambda: Session.http(url, EventsClientExtension()), attempts=1
        ) as session,
        Session.http(url) as client,
    ):
        with telemetry.ExpectedOutcomes(
            (
                telemetry.Outcome(
                    name=f"MCP send events/stream {TASK_CREATED}", code="-32000"
                ),
            )
        ):
            feed = await session.follow(TASK_CREATED, on_loss="resume")
            received = asyncio.create_task(anext(feed.__aiter__()))
            await feed.wait_active()
        task = await start_task(client, "Hold until SIGTERM.")
        occurrence = await asyncio.wait_for(received, READY_SECONDS)
        assert occurrence.event_id == task.task_id
        await wait_for_line(agent, "MODEL HELD")
        status = await task.status()
        agent.send_signal(signal.SIGTERM)
        lines = await stopped(agent)
        final_status = await task.status()
        server.send_signal(signal.SIGTERM)
        server_lines = await stopped(server)
    assert error_records(capfire) == []
    assert agent.returncode == 0
    assert any(
        "EXPORTED agent run {task_id} | INTERNAL | False" in line for line in lines
    )
    assert any(
        "EXPORTED event agent task {task_id} | INTERNAL | False" in line
        for line in lines
    )
    assert not any(
        marker in line
        for line in lines
        for marker in ("task failed", "fail_task", "complete_task")
    )
    assert exported_before_flush(lines)
    assert status.status == "working"
    assert final_status.status == "working"
    server_records = exported_before_flush(server_lines)
    assert any("EXPORTED events/stream | SERVER" in line for line in server_records)
