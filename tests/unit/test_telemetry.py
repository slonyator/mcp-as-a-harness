from typing import Final

import pytest
from logfire.testing import CaptureLogfire
from mcp import MCPError
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import StatusCode

from mcp_harness import telemetry
from mcp_harness.telemetry import ExpectedOutcomes, Outcome
from tests.spans import ERROR_LEVEL, exception_types

STREAM: Final = "events/stream"
CLOSED: Final = "-32000"
INVALID: Final = "-32602"
WARNING_LEVEL: Final = 13
LOST_STREAM: Final = (Outcome(STREAM, CLOSED),)


class TestConfigure:
    def test_sends_only_when_a_token_is_present(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        received: list[tuple[str, str, bool | None]] = []

        def configure(
            *,
            service_name: str,
            send_to_logfire: str,
            distributed_tracing: bool | None,
        ) -> None:
            received.append((service_name, send_to_logfire, distributed_tracing))

        monkeypatch.setattr("logfire.configure", configure)

        telemetry.configure("svc")

        assert received == [("svc", "if-token-present", None)]

    def test_passes_distributed_tracing_through(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        received: list[bool | None] = []

        def configure(
            *,
            service_name: str,
            send_to_logfire: str,
            distributed_tracing: bool | None,
        ) -> None:
            _ = (service_name, send_to_logfire)
            received.append(distributed_tracing)

        monkeypatch.setattr("logfire.configure", configure)

        telemetry.configure("svc", distributed_tracing=True)

        assert received == [True]


def finished(capfire: CaptureLogfire, name: str = "request") -> ReadableSpan:
    [span] = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == name
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]
    return span


def fail_in_span(method: str, code: str | None, error: Exception) -> None:
    with trace.get_tracer("test").start_as_current_span(
        "request", attributes={"mcp.method.name": method}
    ) as span:
        if code is not None:
            span.set_attribute("rpc.response.status_code", code)
        raise error


def raise_in_span(method: str, code: str | None, error: Exception) -> None:
    """End a span the way the mcp SDK does: the exception lands before the status."""
    with pytest.raises(type(error)):
        fail_in_span(method, code, error)


def status_then_exception(method: str, code: str) -> None:
    """End a span that sets its status before it records the exception."""
    with trace.get_tracer("test").start_as_current_span(
        "request", attributes={"mcp.method.name": method}
    ) as span:
        span.set_attribute("rpc.response.status_code", code)
        span.set_status(StatusCode.ERROR, "failed")
        span.record_exception(MCPError(int(code), "failed"))


def level(span: ReadableSpan) -> int | None:
    value = (span.attributes or {}).get("logfire.level_num")
    return value if isinstance(value, int) else None


def assert_warning(span: ReadableSpan) -> None:
    assert level(span) == WARNING_LEVEL
    assert span.status.status_code is StatusCode.UNSET
    assert exception_types(span) == []


def assert_error(span: ReadableSpan, raised: str) -> None:
    assert level(span) == ERROR_LEVEL
    assert span.status.status_code is StatusCode.ERROR
    assert exception_types(span) == [raised]


class TestOnStart:
    def test_a_matched_outcome_recorded_before_its_status_is_a_warning(
        self, capfire: CaptureLogfire
    ) -> None:
        with ExpectedOutcomes(LOST_STREAM):
            raise_in_span(STREAM, CLOSED, MCPError(-32000, "Connection closed"))
        span = finished(capfire)
        assert_warning(span)
        assert (span.attributes or {})["rpc.response.status_code"] == CLOSED
        assert (span.attributes or {})["mcp.method.name"] == STREAM

    def test_a_matched_outcome_recorded_after_its_status_is_a_warning(
        self, capfire: CaptureLogfire
    ) -> None:
        with ExpectedOutcomes(LOST_STREAM):
            status_then_exception(STREAM, CLOSED)
        assert_warning(finished(capfire))

    def test_another_code_raised_stays_an_error(self, capfire: CaptureLogfire) -> None:
        with ExpectedOutcomes(LOST_STREAM):
            raise_in_span(STREAM, INVALID, MCPError(-32602, "invalid"))
        assert_error(finished(capfire), "mcp.shared.exceptions.MCPError")

    def test_another_code_with_its_status_first_stays_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        with ExpectedOutcomes(LOST_STREAM):
            status_then_exception(STREAM, INVALID)
        span = finished(capfire)
        assert_error(span, "mcp.shared.exceptions.MCPError")
        assert span.status.description == "failed"

    def test_another_exception_without_a_code_stays_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        with ExpectedOutcomes(LOST_STREAM):
            raise_in_span(STREAM, None, ValueError("bad"))
        assert_error(finished(capfire), "ValueError")

    def test_the_code_on_another_method_stays_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        with ExpectedOutcomes(LOST_STREAM):
            raise_in_span("tools/call", CLOSED, MCPError(-32000, "closed"))
        assert_error(finished(capfire), "mcp.shared.exceptions.MCPError")

    def test_a_span_that_ends_normally_is_left_as_it_is(
        self, capfire: CaptureLogfire
    ) -> None:
        with (
            ExpectedOutcomes(LOST_STREAM),
            trace.get_tracer("test").start_as_current_span(
                "request", attributes={"mcp.method.name": STREAM}
            ),
        ):
            pass
        span = finished(capfire)
        assert level(span) is None
        assert span.status.status_code is StatusCode.UNSET
        assert list(span.events) == []

    @pytest.mark.parametrize("code", [CLOSED, INVALID], ids=["matched", "unmatched"])
    def test_other_events_pass_through(
        self, capfire: CaptureLogfire, code: str
    ) -> None:
        with (
            ExpectedOutcomes(LOST_STREAM),
            trace.get_tracer("test").start_as_current_span(
                "request", attributes={"mcp.method.name": STREAM}
            ) as span,
        ):
            span.add_event("progress", {"step": 1})
            span.set_attribute("rpc.response.status_code", code)
            span.set_status(StatusCode.ERROR, "failed")
        events = finished(capfire).events
        assert [(event.name, dict(event.attributes or {})) for event in events] == [
            ("progress", {"step": 1})
        ]

    def test_replayed_exceptions_keep_their_timestamps(
        self, capfire: CaptureLogfire
    ) -> None:
        with ExpectedOutcomes(LOST_STREAM):
            raise_in_span(STREAM, INVALID, MCPError(-32602, "invalid"))
        span = finished(capfire)
        [event] = span.events
        assert span.start_time is not None
        assert span.end_time is not None
        assert span.start_time <= event.timestamp <= span.end_time

    def test_a_span_started_after_the_scope_keeps_its_error(
        self, capfire: CaptureLogfire
    ) -> None:
        with ExpectedOutcomes(LOST_STREAM):
            pass
        raise_in_span(STREAM, CLOSED, MCPError(-32000, "closed"))
        assert_error(finished(capfire), "mcp.shared.exceptions.MCPError")
