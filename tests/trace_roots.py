"""Pytest plugin that makes each test's span the root of its own trace.

Logfire's pytest plugin opens one span per session and nests every test span
under it, so a trace id then names the whole run. This wrapper runs outside the
plugin's and clears the active trace context, so a trace id names one test.
"""

from collections.abc import Generator
from typing import final

import pytest
from opentelemetry import context as otel_context


@final
class TraceRoots:
    """The hook implementation that detaches each test from the session trace."""

    @pytest.hookimpl(wrapper=True, tryfirst=True)
    def pytest_runtest_protocol(self) -> Generator[None]:
        """Run the test protocol with an empty trace context."""
        token = otel_context.attach(otel_context.Context())
        try:
            yield
        finally:
            otel_context.detach(token)
