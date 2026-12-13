"""Telemetry capture for tests: always in memory, optionally also sent to Logfire.

The stock capture reconfigures Logfire for every test with sequential trace ids
and a fake clock that starts in 1970. That is right for assertions and wrong
for a hosted trace, so a run that sends telemetry configures Logfire once with
real ids and clocks and hands every test the same in-memory exporter, emptied.
"""

from typing import final, override

import logfire
from logfire import Logfire
from logfire.testing import (
    CaptureLogfire,
    IncrementalIdGenerator,
    TestExporter,
    TestLogExporter,
    TimeGenerator,
)
from opentelemetry.sdk._logs.export import SimpleLogRecordProcessor
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import ReadableSpan, SpanProcessor
from opentelemetry.sdk.trace.export import SimpleSpanProcessor

FLUSH_TIMEOUT_MILLIS = 30_000


def memory_capture() -> CaptureLogfire:
    """Configure Logfire to keep everything in memory with deterministic ids."""
    exporter = TestExporter()
    metrics_reader = InMemoryMetricReader()
    time_generator = TimeGenerator()
    log_exporter = TestLogExporter(time_generator)
    _ = logfire.configure(
        send_to_logfire=False,
        console=False,
        distributed_tracing=True,
        advanced=logfire.AdvancedOptions(
            id_generator=IncrementalIdGenerator(),
            ns_timestamp_generator=time_generator,
            log_record_processors=[SimpleLogRecordProcessor(log_exporter)],
        ),
        additional_span_processors=[SimpleSpanProcessor(exporter)],
        metrics=logfire.MetricsOptions(additional_readers=[metrics_reader]),
    )
    return CaptureLogfire(
        exporter=exporter, metrics_reader=metrics_reader, log_exporter=log_exporter
    )


@final
class SentCounter(SpanProcessor):
    """Counts the finished spans and distinct traces that leave the process."""

    def __init__(self) -> None:
        self.trace_ids: set[int] = set()
        self.records: int = 0

    @override
    def on_end(self, span: ReadableSpan) -> None:
        """Count one finished span or log record."""
        self.records += 1
        context = span.get_span_context()
        if context is not None:
            self.trace_ids.add(context.trace_id)


@final
class SessionCapture:
    """One Logfire configuration for a whole run, captured in memory per test."""

    def __init__(
        self, *, send: bool, service_name: str, plugin: Logfire | None = None
    ) -> None:
        """Configure Logfire once, sending to the hosted project when `send`.

        `plugin` is the pytest plugin's instance; its test spans leave through
        a provider of their own, so the sent counts include them.
        """
        self._exporter = TestExporter()
        self._sent = SentCounter()
        self._capture = CaptureLogfire(
            exporter=self._exporter,
            metrics_reader=InMemoryMetricReader(),
            log_exporter=TestLogExporter(TimeGenerator()),
        )
        _ = logfire.configure(
            send_to_logfire=send,
            console=False,
            service_name=service_name,
            distributed_tracing=True,
            additional_span_processors=[
                SimpleSpanProcessor(self._exporter),
                self._sent,
            ],
        )
        if plugin is not None:
            plugin.config.get_tracer_provider().add_span_processor(self._sent)

    def capture(self) -> CaptureLogfire:
        """Return the shared capture, emptied for the next test."""
        self._exporter.clear()
        return self._capture

    def flush(self) -> bool:
        """Send everything still queued; false when the flush timed out."""
        return logfire.force_flush(FLUSH_TIMEOUT_MILLIS)

    def summary(self) -> str:
        """Say how many traces and records the session has emitted so far."""
        return f"sent {len(self._sent.trace_ids)} traces, {self._sent.records} records"
