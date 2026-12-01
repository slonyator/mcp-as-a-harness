"""Event streams that end because their server went away are warnings."""

import pytest
from logfire.testing import CaptureLogfire
from opentelemetry import trace
from opentelemetry.trace import StatusCode

from mcp_harness.client_agent.stream_loss import expected_stream_loss
from tests.client_agent.support import ERROR, WARN

_STREAM = "MCP send events/stream task.completed"


def _levels(capfire: CaptureLogfire) -> dict[str, object]:
    return {
        span.name: (span.attributes or {}).get("logfire.level_num")
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("logfire.span_type") != "pending_span"
    }


def _fail(name: str) -> None:
    tracer = trace.get_tracer("test")
    with tracer.start_as_current_span(name) as span:
        span.set_status(StatusCode.ERROR, "SSE stream ended without a response")


@pytest.mark.asyncio
async def test_a_failed_events_stream_span_is_a_warning(
    capfire: CaptureLogfire,
) -> None:
    with expected_stream_loss():
        _fail(_STREAM)
        _fail("MCP send tools/call get_task")
    assert _levels(capfire) == {_STREAM: WARN, "MCP send tools/call get_task": ERROR}


@pytest.mark.asyncio
async def test_spans_after_the_scope_keep_their_error_level(
    capfire: CaptureLogfire,
) -> None:
    with expected_stream_loss():
        pass
    _fail(_STREAM)
    assert _levels(capfire) == {_STREAM: ERROR}
