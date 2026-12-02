"""Record the loss of an event stream, which a server restart causes, as a warning.

When the server goes away, the mcp SDK's HTTP transport answers the open
`events/stream` request with a synthesized `CONNECTION_CLOSED` error. The SDK
then records that code on the request's `MCP send events/stream` span and sets
the span's status to error, which Logfire shows as an error. The client agent
handles the loss by reconnecting, so it should show a warning.

The decision is made on that outcome, when the SDK sets the status: for the
`CONNECTION_CLOSED` code the span gets the warning level and keeps its unset
status. Every other status, such as another error code or an exception, is set
as before. Only the spans of `events/stream` requests are looked at.
"""

from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Final, cast, final, override

import logfire
from opentelemetry.context import Context
from opentelemetry.sdk.trace import Span, SpanProcessor
from opentelemetry.trace import Status, StatusCode

type SetStatus = Callable[[Status | StatusCode, str | None], None]
_STREAM_SPAN_PREFIX: Final = "MCP send events/stream"
_RESPONSE_CODE: Final = "rpc.response.status_code"
_CONNECTION_CLOSED: Final = "-32000"
"""The JSON-RPC code of a connection that closed with the request still open."""
_LEVEL_NUM: Final = "logfire.level_num"
_WARNING: Final = 13


@final
class _StreamLoss(SpanProcessor):
    """Decide the outcome of every event stream span started while enabled."""

    def __init__(self) -> None:
        self.enabled = True

    @override
    def on_start(self, span: Span, parent_context: Context | None = None) -> None:
        """Replace `set_status` on the span of one event stream request.

        The span is this one request's own; replacing the method on it leaves
        every other span, and the SDK's class, as they are.
        """
        if not (self.enabled and span.name.startswith(_STREAM_SPAN_PREFIX)):
            return
        set_status = cast("SetStatus", span.set_status)

        def decide(status: Status | StatusCode, description: str | None = None) -> None:
            if (span.attributes or {}).get(_RESPONSE_CODE) == _CONNECTION_CLOSED:
                span.set_attribute(_LEVEL_NUM, _WARNING)
            else:
                set_status(status, description)

        cast("dict[str, SetStatus]", vars(span))["set_status"] = decide


@contextmanager
def expected_stream_loss() -> Generator[None]:
    """Record event stream spans started in this scope by their outcome.

    A provider cannot drop a processor, so leaving the scope makes this one
    stop doing anything.
    """
    processor = _StreamLoss()
    provider = logfire.DEFAULT_LOGFIRE_INSTANCE.config.get_tracer_provider()
    provider.add_span_processor(processor)
    try:
        yield
    finally:
        processor.enabled = False
