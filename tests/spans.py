"""Read the spans captured in memory, for every test package."""

from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanKind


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


def exception_types(span: ReadableSpan) -> list[object]:
    """The types of the exceptions recorded on the span."""
    return [
        event.attributes["exception.type"]
        for event in span.events
        if event.name == "exception" and event.attributes is not None
    ]
