import logfire
import pytest
from fastapi import FastAPI
from logfire.testing import CaptureLogfire
from opentelemetry import trace

from tests.support.client import instrumentation_undone

NATIVE_SCOPE = "fastapi"


def native_span_names(capfire: CaptureLogfire) -> list[str]:
    with trace.get_tracer(NATIVE_SCOPE).start_as_current_span("native request"):
        pass
    return [span.name for span in capfire.exporter.exported_spans]


class TestInstrumentationUndone:
    def test_restores_the_spans_fastapi_makes_itself(
        self, capfire: CaptureLogfire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        with instrumentation_undone(monkeypatch):
            _ = logfire.instrument_fastapi(FastAPI())

        assert "native request" in native_span_names(capfire)
