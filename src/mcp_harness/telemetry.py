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

import re
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from functools import partial
from time import time_ns
from types import TracebackType
from typing import Final, Protocol, Self, TextIO, cast, final, override

import logfire
from opentelemetry.context import Context
from opentelemetry.sdk.trace import Span, SpanProcessor
from opentelemetry.trace import Status, StatusCode
from opentelemetry.util.types import Attributes

_METHOD: Final = "mcp.method.name"
_RESPONSE_CODE: Final = "rpc.response.status_code"
_HTTP_STATUS: Final = "http.status_code"
_LEVEL_NUM: Final = "logfire.level_num"
_WARNING: Final = 13
_EXCEPTION: Final = "exception"

type _SetStatus = Callable[[Status | StatusCode, str | None], None]
type _AddEvent = Callable[[str, Attributes, int | None], None]
type _End = Callable[[int | None], None]


class _RecordException(Protocol):
    def __call__(
        self,
        exception: BaseException,
        attributes: Attributes = None,
        timestamp: int | None = None,
        *,
        escaped: bool = False,
    ) -> None: ...


type _Patch = _SetStatus | _AddEvent | _End | _RecordException


@final
class Service:
    """One service's Logfire setup and drain."""

    def __init__(
        self, service_name: str, *, distributed_tracing: bool | None = None
    ) -> None:
        """Name the service and whether it joins distributed traces."""
        self._service_name = service_name
        self._distributed_tracing = distributed_tracing

    def configure(self) -> None:
        """Configure Logfire for the service, sending only when a token is present."""
        _ = logfire.configure(
            service_name=self._service_name,
            send_to_logfire="if-token-present",
            distributed_tracing=self._distributed_tracing,
        )

    def flush(self) -> None:
        """Drain finished telemetry and report the SDK's result on stderr."""
        completed = logfire.force_flush()
        output = cast("TextIO", sys.stderr)
        _ = output.write(
            "Telemetry flush completed\n"
            if completed
            else "Telemetry flush timed out\n"
        )
        output.flush()


@dataclass(frozen=True, slots=True)
class Outcome:
    """One expected outcome; every field given must hold.

    Known when the span starts: `method`, the `mcp.method.name` attribute the
    mcp SDK sets; `name`, the exact span name; `within`, the name of this span
    or of an ancestor started in scope. Decided when it ends: `code`, the
    `rpc.response.status_code` attribute, such as `"-32000"`; `message`, a
    regular expression the status description must match in full; `raised`,
    the types that cover every recorded exception, subclasses included, of
    which at least one was recorded; `http_status`, the `http.status_code`
    attribute of a request span.
    """

    method: str | None = None
    code: str | None = None
    name: str | None = None
    within: str | None = None
    message: str | None = None
    raised: tuple[type[BaseException], ...] = ()
    http_status: int | None = None

    def __post_init__(self) -> None:
        """Reject an outcome that would turn any error of its spans into a warning.

        Raises:
            ValueError: None of the fields decided at end is given.
        """
        if (
            self.code is None
            and self.message is None
            and not self.raised
            and self.http_status is None
        ):
            msg = "an expected outcome needs code, message, raised or http_status"
            raise ValueError(msg)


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
    forget: Callable[[], None]
    set_status: _SetStatus
    add_event: _AddEvent
    record_exception: _RecordException
    end: _End
    status: tuple[Status | StatusCode, str | None] | None = None
    description: str | None = None
    events: list[_Event] = field(default_factory=list[_Event])
    raised: list[BaseException] = field(default_factory=list[BaseException])

    def install(self) -> None:
        methods = cast("dict[str, _Patch]", vars(self.span))
        methods["set_status"] = self.hold_status
        methods["add_event"] = self.hold_event
        methods["record_exception"] = self.note_exception
        methods["end"] = self.decide

    def hold_status(
        self, status: Status | StatusCode, description: str | None = None
    ) -> None:
        self.status = (status, description)
        self.description = (
            status.description if isinstance(status, Status) else description
        )

    def hold_event(
        self, name: str, attributes: Attributes = None, timestamp: int | None = None
    ) -> None:
        if name == _EXCEPTION:
            self.events.append(_Event(name, attributes, timestamp or time_ns()))
        else:
            self.add_event(name, attributes, timestamp)

    def note_exception(
        self,
        exception: BaseException,
        attributes: Attributes = None,
        timestamp: int | None = None,
        *,
        escaped: bool = False,
    ) -> None:
        self.raised.append(exception)
        self.record_exception(exception, attributes, timestamp, escaped=escaped)

    def _ends(self, outcome: Outcome) -> bool:
        """Whether the fields decided at end hold for what the span recorded."""
        attributes = self.span.attributes or {}
        code = attributes.get(_RESPONSE_CODE)
        return all(
            (
                outcome.code is None or code == outcome.code,
                outcome.http_status is None
                or attributes.get(_HTTP_STATUS) == outcome.http_status,
                outcome.message is None
                or (
                    self.description is not None
                    and re.fullmatch(outcome.message, self.description) is not None
                ),
                not outcome.raised
                or (
                    bool(self.raised)
                    and all(isinstance(error, outcome.raised) for error in self.raised)
                ),
            )
        )

    def decide(self, end_time: int | None = None) -> None:
        self.forget()
        if self.status is not None or self.events:
            if any(self._ends(outcome) for outcome in self.outcomes):
                self.span.set_attribute(_LEVEL_NUM, _WARNING)
            else:
                for event in self.events:
                    self.add_event(event.name, event.attributes, event.timestamp)
                if self.status is not None:
                    self.set_status(*self.status)
        self.status = None
        self.events.clear()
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
        self._inside: dict[int, frozenset[str]] = {}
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
        parent = span.parent
        inside = frozenset[str]() if parent is None else self._ancestry(parent.span_id)
        if any(o.within == span.name for o in self._outcomes):
            inside |= {span.name}
        outcomes = tuple(o for o in self._outcomes if self._starts(o, span, inside))
        if not outcomes:
            return
        span_id = span.get_span_context().span_id
        if inside:
            self._inside[span_id] = inside
        _Held(
            span,
            outcomes,
            partial(self._forget, span_id),
            cast("_SetStatus", span.set_status),
            cast("_AddEvent", span.add_event),
            cast("_RecordException", span.record_exception),
            cast("_End", span.end),
        ).install()

    def _ancestry(self, parent_id: int) -> frozenset[str]:
        return self._inside.get(parent_id, frozenset[str]())

    def _forget(self, span_id: int) -> None:
        _ = self._inside.pop(span_id, frozenset[str]())

    @staticmethod
    def _starts(outcome: Outcome, span: Span, inside: frozenset[str]) -> bool:
        """Whether the fields known at start hold for `span`."""
        method = (span.attributes or {}).get(_METHOD)
        return all(
            (
                outcome.method is None or method == outcome.method,
                outcome.name is None or span.name == outcome.name,
                outcome.within is None or outcome.within in inside,
            )
        )
