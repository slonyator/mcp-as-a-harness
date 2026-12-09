"""Read the spans captured in memory, for every test package."""

from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind, StatusCode

ERROR_LEVEL = 17


def server_span(capfire: CaptureLogfire, name: str) -> ReadableSpan:
    """The one finished server span called `name`."""
    [span] = [
        span
        for span in capfire.exporter.exported_spans
        if span.name == name
        and span.kind is SpanKind.SERVER
        and span.attributes is not None
        and span.attributes.get("logfire.span_type") != "pending_span"
    ]
    return span


def exception_types(span: ReadableSpan) -> list[str]:
    """The types of the exceptions recorded on the span."""
    return [
        str(event.attributes["exception.type"])
        for event in span.events
        if event.name == "exception" and event.attributes is not None
    ]


def logs(capfire: CaptureLogfire, template: str) -> list[ReadableSpan]:
    """Finished spans and logs with the given template, without pending spans."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.attributes is not None
        and span.attributes.get("logfire.msg_template") == template
        and span.attributes.get("logfire.span_type") != "pending_span"
    ]


def error_records(capfire: CaptureLogfire) -> list[ReadableSpan]:
    """Finished spans and logs with error level, error status or an exception."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.attributes is not None
        and span.attributes.get("logfire.span_type") != "pending_span"
        and (
            int(str(span.attributes.get("logfire.level_num", 0))) >= ERROR_LEVEL
            or span.status.status_code is StatusCode.ERROR
            or any(event.name == "exception" for event in span.events)
        )
    ]
