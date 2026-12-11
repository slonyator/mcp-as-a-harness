"""Logfire configuration and the expected-outcome span processor.

Every service entry point configures Logfire here. A service whose frameworks
record an outcome it expects, such as a stream that a server restart closes,
as an error installs `ExpectedOutcomes` with its own matches, so that outcome
exports as a warning instead.

The OpenTelemetry SDK cannot remove an event from a span, and a framework
usually records the exception before it sets the error status, so neither can
be undone once it lands. On each candidate span the processor therefore holds
back the status and the `exception` events, and decides when the span ends: a
matched outcome gets the warning level and drops both, any other outcome gets
both replayed. The decision runs inside the span's own `end`, because a span's
attributes are frozen before any processor hears that it ended.
"""

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from time import time_ns
from types import TracebackType
from typing import Final, Self, cast, final, override

import logfire
from opentelemetry.context import Context
from opentelemetry.sdk.trace import Span, SpanProcessor
from opentelemetry.trace import Status, StatusCode
from opentelemetry.util.types import Attributes

_METHOD: Final = "mcp.method.name"
_RESPONSE_CODE: Final = "rpc.response.status_code"
_LEVEL_NUM: Final = "logfire.level_num"
_WARNING: Final = 13
_EXCEPTION: Final = "exception"

type _SetStatus = Callable[[Status | StatusCode, str | None], None]
type _AddEvent = Callable[[str, Attributes, int | None], None]
type _End = Callable[[int | None], None]


def configure(service_name: str, *, distributed_tracing: bool | None = None) -> None:
    """Configure Logfire for a service, sending only when a token is present."""
    _ = logfire.configure(
        service_name=service_name,
        send_to_logfire="if-token-present",
        distributed_tracing=distributed_tracing,
    )


@dataclass(frozen=True, slots=True)
class Outcome:
    """One expected outcome: the request method and the response code it ends with.

    `method` is the `mcp.method.name` attribute the mcp SDK sets when it starts
    the span; `code` is the `rpc.response.status_code` attribute, such as
    `"-32000"`.
    """

    method: str
    code: str


@dataclass(slots=True)
class _Event:
    name: str
    attributes: Attributes
    timestamp: int


@dataclass(slots=True)
class _Held:
    """What a candidate span has been asked to record, until it ends."""

    span: Span
    outcomes: tuple[Outcome, ...]
    set_status: _SetStatus
    add_event: _AddEvent
    end: _End
    status: tuple[Status | StatusCode, str | None] | None = None
    events: list[_Event] = field(default_factory=list[_Event])

    def hold_status(
        self, status: Status | StatusCode, description: str | None = None
    ) -> None:
        self.status = (status, description)

    def hold_event(
        self, name: str, attributes: Attributes = None, timestamp: int | None = None
    ) -> None:
        if name == _EXCEPTION:
            self.events.append(_Event(name, attributes, timestamp or time_ns()))
        else:
            self.add_event(name, attributes, timestamp)

    def decide(self, end_time: int | None = None) -> None:
        code = (self.span.attributes or {}).get(_RESPONSE_CODE)
        if any(outcome.code == code for outcome in self.outcomes):
            self.span.set_attribute(_LEVEL_NUM, _WARNING)
        else:
            for event in self.events:
                self.add_event(event.name, event.attributes, event.timestamp)
            if self.status is not None:
                self.set_status(*self.status)
        self.end(end_time)


@final
class ExpectedOutcomes(SpanProcessor):
    """Export the listed outcomes of spans started in its scope as warnings.

    Entering the scope adds this processor to the tracer provider. A provider
    cannot drop a processor, so leaving the scope makes it stop doing anything.
    """

    def __init__(self, outcomes: Iterable[Outcome]) -> None:
        """Match `outcomes`, starting enabled, outside any scope."""
        self._outcomes = tuple(outcomes)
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
        """Hold back the status and exceptions of a span an outcome may match.

        The methods are replaced on this one span instance, so every other span,
        and the SDK's class, stay as they are.
        """
        if not self.enabled:
            return
        method = (span.attributes or {}).get(_METHOD)
        outcomes = tuple(o for o in self._outcomes if o.method == method)
        if not outcomes:
            return
        held = _Held(
            span,
            outcomes,
            cast("_SetStatus", span.set_status),
            cast("_AddEvent", span.add_event),
            cast("_End", span.end),
        )
        methods = cast("dict[str, _SetStatus | _AddEvent | _End]", vars(span))
        methods["set_status"] = held.hold_status
        methods["add_event"] = held.hold_event
        methods["end"] = held.decide
