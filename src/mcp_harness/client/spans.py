"""Record the loss of an event stream, which a server restart causes, as a warning.

When the server goes away, the mcp SDK's HTTP transport answers the open
`events/stream` request with a synthesized `CONNECTION_CLOSED` error. The SDK
then records that code on the request's `MCP send events/stream` span and sets
the span's status to error, which Logfire shows as an error. The client agent
handles the loss by reconnecting, so it should show a warning.

The decision is made on that outcome, when the SDK sets the status: for the
`CONNECTION_CLOSED` code the span gets the warning level and keeps its unset
status. Every other status, such as another error code or an exception, is set
as before. Only the spans of `events/stream` requests are looked at, found by the
`mcp.method.name` attribute the SDK sets when it starts the span, not by the
span's name.
"""

from collections.abc import Callable
from functools import partial
from types import TracebackType
from typing import Final, Self, cast, final, override

import logfire
from opentelemetry.context import Context
from opentelemetry.sdk.trace import Span, SpanProcessor
from opentelemetry.trace import Status, StatusCode

type SetStatus = Callable[[Status | StatusCode, str | None], None]
_METHOD: Final = "mcp.method.name"
_STREAM_METHOD: Final = "events/stream"
_RESPONSE_CODE: Final = "rpc.response.status_code"
_CONNECTION_CLOSED: Final = "-32000"
"""The JSON-RPC code of a connection that closed with the request still open."""
_LEVEL_NUM: Final = "logfire.level_num"
_WARNING: Final = 13


@final
class StreamLoss(SpanProcessor):
    """Decide the outcome of every event stream span started in its scope.

    Entering the scope adds this processor to the tracer provider. A provider
    cannot drop a processor, so leaving the scope makes it stop doing anything.
    """

    def __init__(self) -> None:
        """Start enabled, outside any scope."""
        self.enabled = True

    def __enter__(self) -> Self:
        """Add this processor to the tracer provider."""
        provider = logfire.DEFAULT_LOGFIRE_INSTANCE.config.get_tracer_provider()
        provider.add_span_processor(self)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Stop deciding outcomes."""
        self.enabled = False

    @override
    def on_start(self, span: Span, parent_context: Context | None = None) -> None:
        """Replace `set_status` on the span of one event stream request.

        The span is this one request's own; replacing the method on it leaves
        every other span, and the SDK's class, as they are.
        """
        if not (
            self.enabled and (span.attributes or {}).get(_METHOD) == _STREAM_METHOD
        ):
            return
        set_status = cast("SetStatus", span.set_status)
        decide = partial(self._decide, span, set_status)
        cast("dict[str, SetStatus]", vars(span))["set_status"] = decide

    @staticmethod
    def _decide(
        span: Span,
        set_status: SetStatus,
        status: Status | StatusCode,
        description: str | None = None,
    ) -> None:
        """Mark a closed connection as a warning; set any other status as before."""
        if (span.attributes or {}).get(_RESPONSE_CODE) == _CONNECTION_CLOSED:
            span.set_attribute(_LEVEL_NUM, _WARNING)
        else:
            set_status(status, description)
