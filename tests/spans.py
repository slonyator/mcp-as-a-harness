"""Read the spans captured in memory, for every test package."""

from logfire.testing import CaptureLogfire
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.trace import SpanContext, SpanKind, StatusCode
from opentelemetry.util.types import AttributeValue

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


def scope_name(span: ReadableSpan) -> str | None:
    """The name of the instrumentation scope that produced the span."""
    scope = span.instrumentation_scope
    return scope.name if scope is not None else None


def logs(capfire: CaptureLogfire, template: str) -> list[ReadableSpan]:
    """Finished spans and logs with the given template, without pending spans."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.attributes is not None
        and span.attributes.get("logfire.msg_template") == template
        and span.attributes.get("logfire.span_type") != "pending_span"
    ]


def attribute_levels(
    capfire: CaptureLogfire, template: str, attribute: str
) -> list[tuple[AttributeValue | None, AttributeValue | None, bool]]:
    """The value of `attribute`, the level number and whether the exported name
    and the message template are both `template`, for every finished record
    that has either."""
    return [
        (
            (span.attributes or {}).get(attribute),
            (span.attributes or {}).get("logfire.level_num"),
            span.name == template
            and (span.attributes or {}).get("logfire.msg_template") == template,
        )
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("logfire.span_type") != "pending_span"
        and template in (span.name, (span.attributes or {}).get("logfire.msg_template"))
    ]


def is_error(span: ReadableSpan) -> bool:
    """Whether the span or log has error level, error status or an exception."""
    level = (span.attributes or {}).get("logfire.level_num")
    return (
        span.status.status_code is StatusCode.ERROR
        or (isinstance(level, int) and level >= ERROR_LEVEL)
        or any(event.name == "exception" for event in span.events)
    )


def error_records(capfire: CaptureLogfire) -> list[ReadableSpan]:
    """Finished spans and logs with error level, error status or an exception."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if (span.attributes or {}).get("logfire.span_type") != "pending_span"
        and is_error(span)
    ]


def finished(capfire: CaptureLogfire, prefix: str) -> list[ReadableSpan]:
    """Finished spans and logs whose name starts with `prefix`, in export order."""
    return [
        span
        for span in capfire.exporter.exported_spans
        if span.name.startswith(prefix)
        and (span.attributes or {}).get("logfire.span_type") != "pending_span"
    ]


def descends_from(
    capfire: CaptureLogfire, span: ReadableSpan, ancestor: ReadableSpan
) -> bool:
    """Follow finished parent spans across local and remote boundaries."""
    parents = {
        span_context(record).span_id: record.parent
        for record in capfire.exporter.exported_spans
        if (record.attributes or {}).get("logfire.span_type") != "pending_span"
    }
    context = span_context(ancestor)
    parent = span.parent
    while parent is not None and parent.trace_id == context.trace_id:
        if parent.span_id == context.span_id:
            return True
        parent = parents.get(parent.span_id)
    return False


def span_context(span: ReadableSpan) -> SpanContext:
    """Read the context of an exported record."""
    context = span.get_span_context()
    assert context is not None
    return context
