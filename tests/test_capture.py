import logfire
from logfire.testing import CaptureLogfire

from tests.capture import SessionCapture, memory_capture

YEAR_2001_NS = 1_000_000_000_000_000_000


def span_names(capture: CaptureLogfire) -> list[str]:
    return [
        span.name
        for span in capture.exporter.exported_spans
        if span.attributes is not None
        and span.attributes.get("logfire.span_type") != "pending_span"
    ]


class TestMemoryCapture:
    def test_records_what_the_code_under_test_emits(self) -> None:
        capture = memory_capture()

        logfire.info("something happened")

        assert span_names(capture) == ["something happened"]


class TestSessionCapture:
    def test_records_what_the_code_under_test_emits(self) -> None:
        session = SessionCapture(send=False, service_name="capture-test")

        capture = session.capture()
        logfire.info("something happened")

        assert span_names(capture) == ["something happened"]

    def test_each_test_starts_from_an_empty_capture(self) -> None:
        session = SessionCapture(send=False, service_name="capture-test")
        first = session.capture()
        logfire.info("earlier test")

        second = session.capture()

        assert second is first
        assert span_names(second) == []

    def test_spans_carry_real_timestamps(self) -> None:
        session = SessionCapture(send=False, service_name="capture-test")

        capture = session.capture()
        logfire.info("something happened")

        [span] = [
            span
            for span in capture.exporter.exported_spans
            if span.attributes is not None
            and span.attributes.get("logfire.span_type") != "pending_span"
        ]
        assert span.start_time is not None
        assert span.start_time > YEAR_2001_NS

    def test_spans_nest_under_an_enclosing_trace(self) -> None:
        session = SessionCapture(send=False, service_name="capture-test")
        capture = session.capture()

        with logfire.span("outer"):
            logfire.info("inner")

        by_name = {span.name: span for span in capture.exporter.exported_spans}
        inner = by_name["inner"]
        outer = by_name["outer"].get_span_context()
        assert outer is not None
        assert inner.parent is not None
        assert inner.parent.trace_id == outer.trace_id

    def test_flush_reports_success_when_nothing_is_sent(self) -> None:
        session = SessionCapture(send=False, service_name="capture-test")

        assert session.flush() is True


class TestSentSummary:
    def test_counts_the_traces_and_records_the_session_emitted(self) -> None:
        session = SessionCapture(send=False, service_name="capture-test")

        with logfire.span("first"):
            logfire.info("inside first")
        with logfire.span("second"):
            pass

        assert session.summary() == "sent 2 traces, 3 records"

    def test_counts_nothing_before_anything_is_emitted(self) -> None:
        session = SessionCapture(send=False, service_name="capture-test")

        assert session.summary() == "sent 0 traces, 0 records"

    def test_counts_the_plugin_instance_spans_too(self) -> None:
        plugin = logfire.configure(
            local=True, send_to_logfire=False, console=False
        ).with_settings(custom_scope_suffix="pytest")
        session = SessionCapture(
            send=False, service_name="capture-test", plugin=plugin
        )

        with plugin.span("a test"):
            pass

        assert session.summary() == "sent 1 traces, 1 records"
