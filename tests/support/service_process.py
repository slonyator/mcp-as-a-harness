"""Real service processes whose finished telemetry stays in an offline batch."""

import asyncio
import os
import sys
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Final, Protocol, TextIO, cast, override

import logfire
import pytest
from logfire import Logfire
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
from mcp_harness.client import __main__ as client_entry
from mcp_harness.mcp_server import __main__ as mcp_entry
from mcp_harness.server_agent import __main__ as agent_entry
from mcp_harness.server_agent.tasks import Agent as TaskAgent
from tests.spans import is_error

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


class Configure(Protocol):
    def __call__(
        self,
        *,
        service_name: str,
        send_to_logfire: bool,
        console: bool,
        distributed_tracing: bool | None,
        additional_span_processors: Sequence[SpanProcessor],
    ) -> Logfire: ...


CONFIGURE: Final = cast("Configure", logfire.configure)


def configure_offline(
    *,
    service_name: str,
    send_to_logfire: str,
    distributed_tracing: bool | None = None,
) -> None:
    _ = send_to_logfire
    _ = CONFIGURE(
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
        patch.setattr(logfire, "configure", configure_offline)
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


if __name__ == "__main__":
    run_child(sys.argv[1], int(sys.argv[2]))
