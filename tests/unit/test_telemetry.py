from typing import Final

import pytest
from logfire.testing import CaptureLogfire
from mcp import MCPError
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import Status, StatusCode

from mcp_harness import telemetry
from mcp_harness.contract import UnavailableError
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

        telemetry.Service("svc").configure()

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

        telemetry.Service("svc", distributed_tracing=True).configure()

        assert received == [True]


class TestFlush:
    def test_reports_that_the_sdk_flush_timed_out(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setattr("logfire.force_flush", lambda: False)
        telemetry.Service("svc").flush()
        captured = capsys.readouterr()
        assert captured.err == "Telemetry flush timed out\n"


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

    def test_a_named_outcome_matches_only_that_span_name(
        self, capfire: CaptureLogfire
    ) -> None:
        outcomes = (Outcome(name="tools/call complete_task", code=CLOSED),)
        with ExpectedOutcomes(outcomes):
            end_named("tools/call complete_task", code=CLOSED)
            end_named("tools/call fail_task", code=CLOSED)
        assert_warning(finished(capfire, "tools/call complete_task"))
        assert_error(
            finished(capfire, "tools/call fail_task"),
            "mcp.shared.exceptions.MCPError",
        )

    @pytest.mark.parametrize(
        ("description", "matched"),
        [
            ("task a is not waiting", True),
            ("task a is not waiting yet", False),
            (None, False),
        ],
        ids=["full", "partial", "none"],
    )
    def test_a_message_must_match_the_whole_status_description(
        self, capfire: CaptureLogfire, description: str | None, *, matched: bool
    ) -> None:
        outcomes = (Outcome(name="call", message=r"task .+ is not waiting"),)
        with (
            ExpectedOutcomes(outcomes),
            trace.get_tracer("test").start_as_current_span("call") as span,
        ):
            span.set_status(Status(StatusCode.ERROR, description))
        exported = finished(capfire, "call")
        assert exported.status.status_code is (
            StatusCode.UNSET if matched else StatusCode.ERROR
        )
        assert level(exported) == (WARNING_LEVEL if matched else ERROR_LEVEL)

    def test_a_raised_outcome_covers_subclasses(self, capfire: CaptureLogfire) -> None:
        with ExpectedOutcomes((Outcome(name="call", raised=(RuntimeError,)),)):
            raise_named("call", NotImplementedError("later"))
        assert_warning(finished(capfire, "call"))

    def test_a_raised_outcome_needs_every_exception_covered(
        self, capfire: CaptureLogfire
    ) -> None:
        with (
            ExpectedOutcomes((Outcome(name="call", raised=(RuntimeError,)),)),
            trace.get_tracer("test").start_as_current_span("call") as span,
        ):
            span.record_exception(RuntimeError("first"))
            span.record_exception(LookupError("second"))
            span.set_status(StatusCode.ERROR, "failed")
        exported = finished(capfire, "call")
        assert exported.status.status_code is StatusCode.ERROR
        assert exception_types(exported) == ["RuntimeError", "LookupError"]

    def test_an_unmatched_exception_without_a_status_keeps_its_event(
        self, capfire: CaptureLogfire
    ) -> None:
        with (
            ExpectedOutcomes((Outcome(name="call", raised=(RuntimeError,)),)),
            trace.get_tracer("test").start_as_current_span("call") as span,
        ):
            span.record_exception(LookupError("noted only"))
        exported = finished(capfire, "call")
        assert exported.status.status_code is StatusCode.UNSET
        assert exception_types(exported) == ["LookupError"]

    def test_a_raised_outcome_needs_an_exception(self, capfire: CaptureLogfire) -> None:
        with (
            ExpectedOutcomes((Outcome(name="call", raised=(RuntimeError,)),)),
            trace.get_tracer("test").start_as_current_span("call") as span,
        ):
            span.set_status(StatusCode.ERROR, "failed")
        assert finished(capfire, "call").status.status_code is StatusCode.ERROR

    def test_within_matches_the_span_and_every_descendant(
        self, capfire: CaptureLogfire
    ) -> None:
        tracer = trace.get_tracer("test")
        with ExpectedOutcomes((Outcome(within="run", raised=(RuntimeError,)),)):
            with (
                pytest.raises(RuntimeError),
                tracer.start_as_current_span("run"),
                tracer.start_as_current_span("child"),
            ):
                fail_named("grandchild", None, RuntimeError("deep"))
            raise_named("sibling", RuntimeError("after"))
        for name in ("run", "child", "grandchild"):
            assert_warning(finished(capfire, name))
        assert_error(finished(capfire, "sibling"), "RuntimeError")

    def test_within_ignores_a_span_started_before_the_scope(
        self, capfire: CaptureLogfire
    ) -> None:
        tracer = trace.get_tracer("test")
        with (
            pytest.raises(RuntimeError),
            tracer.start_as_current_span("run"),
            ExpectedOutcomes((Outcome(within="run", raised=(RuntimeError,)),)),
        ):
            fail_named("child", None, RuntimeError("under an older run"))
        assert_error(finished(capfire, "child"), "RuntimeError")

    @pytest.mark.parametrize("code", [CLOSED, INVALID], ids=["matched", "unmatched"])
    def test_a_second_end_replays_nothing(
        self, capfire: CaptureLogfire, caplog: pytest.LogCaptureFixture, code: str
    ) -> None:
        with ExpectedOutcomes(LOST_STREAM):
            span = trace.get_tracer("test").start_span(
                "request", attributes={"mcp.method.name": STREAM}
            )
        span.set_attribute("rpc.response.status_code", code)
        span.record_exception(MCPError(int(code), "failed"))
        span.set_status(StatusCode.ERROR, "failed")
        span.end()
        with caplog.at_level("WARNING", logger="opentelemetry.sdk.trace"):
            span.end()
        assert [record.getMessage() for record in caplog.records] == [
            "Calling end() on an ended span."
        ]
        assert len(finished(capfire).events) == (0 if code == CLOSED else 1)

    def test_an_http_status_outcome_matches_the_status_of_a_request_span(
        self, capfire: CaptureLogfire
    ) -> None:
        with ExpectedOutcomes((Outcome(http_status=503),)):
            raise_with_status(503, UnavailableError())
        assert_warning(finished(capfire, "POST /tasks"))

    def test_another_http_status_stays_an_error(self, capfire: CaptureLogfire) -> None:
        with ExpectedOutcomes((Outcome(http_status=503),)):
            raise_with_status(500, ValueError("boom"))
        assert_error(finished(capfire, "POST /tasks"), "ValueError")

    def test_a_span_without_an_http_status_stays_an_error(
        self, capfire: CaptureLogfire
    ) -> None:
        with ExpectedOutcomes((Outcome(http_status=503),)):
            raise_named("POST /tasks", UnavailableError())
        assert_error(
            finished(capfire, "POST /tasks"),
            "mcp_harness.contract.connection.UnavailableError",
        )

    def test_an_outcome_without_an_end_field_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="code, message, raised or http_status"):
            _ = Outcome(name="x")

    def test_every_given_field_must_hold(self, capfire: CaptureLogfire) -> None:
        outcomes = (Outcome(name="tools/call complete_task", code=CLOSED),)
        with ExpectedOutcomes(outcomes):
            end_named("tools/call complete_task", code=INVALID)
        assert_error(
            finished(capfire, "tools/call complete_task"),
            "mcp.shared.exceptions.MCPError",
        )


def raise_with_status(status: int, error: Exception) -> None:
    with (
        pytest.raises(type(error)),
        trace.get_tracer("test").start_as_current_span(
            "POST /tasks", attributes={"http.status_code": status}
        ),
    ):
        raise error


def end_named(name: str, *, code: str) -> None:
    error = MCPError(int(code), "failed")
    with pytest.raises(type(error)):
        fail_named(name, code, error)


def fail_named(name: str, code: str | None, error: Exception) -> None:
    with trace.get_tracer("test").start_as_current_span(name) as span:
        if code is not None:
            span.set_attribute("rpc.response.status_code", code)
        raise error


def raise_named(name: str, error: Exception) -> None:
    with pytest.raises(type(error)):
        fail_named(name, None, error)
