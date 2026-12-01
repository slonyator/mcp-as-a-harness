"""Record the loss of an event stream, which a server restart causes, as a warning.

The MCP SDK ends the `MCP send events/stream` span of a stream whose server went
away with an error status, and Logfire records that as an error. Losing the
server is handled by reconnecting, so only the span's level changes: Logfire
keeps a level that is already set, and the status stays as the SDK left it. Any
exception on the span is still recorded, and a failure the client agent does not
handle is logged as an error by the code that fails.
"""

from collections.abc import Generator
from contextlib import contextmanager
from typing import Final, final, override

import logfire
from opentelemetry.context import Context
from opentelemetry.sdk.trace import Span, SpanProcessor

_STREAM_SPAN_PREFIX: Final = "MCP send events/stream"
_LEVEL_NUM: Final = "logfire.level_num"
_WARNING: Final = 13


@final
class _StreamLoss(SpanProcessor):
    """Give every event stream span the warning level, while enabled."""

    def __init__(self) -> None:
        self.enabled = True

    @override
    def on_start(self, span: Span, parent_context: Context | None = None) -> None:
        if self.enabled and span.name.startswith(_STREAM_SPAN_PREFIX):
            span.set_attribute(_LEVEL_NUM, _WARNING)


@contextmanager
def expected_stream_loss() -> Generator[None]:
    """Record event stream spans started in this scope at the warning level."""
    processor = _StreamLoss()
    provider = logfire.DEFAULT_LOGFIRE_INSTANCE.config.get_tracer_provider()
    provider.add_span_processor(processor)
    try:
        yield
    finally:
        # A provider cannot drop a processor, so this one stops doing anything.
        processor.enabled = False
