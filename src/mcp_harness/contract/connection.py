"""One MCP session that is replaced when it is lost."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from contextlib import (
    AbstractAsyncContextManager,
    AsyncExitStack,
    aclosing,
    asynccontextmanager,
    contextmanager,
    suppress,
)
from enum import Enum, auto
from functools import partial
from types import TracebackType
from typing import Final, Self, final

import httpx2
import logfire
from fastmcp import Client
from fastmcp.client.transports import ClientTransport, StreamableHttpTransport
from fastmcp.exceptions import ToolError
from fastmcp_events import EventOccurrence, EventSubscription, models
from mcp import MCPError
from mcp.client.extension import ClientExtension
from mcp.types import (
    INTERNAL_ERROR,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    REQUEST_TIMEOUT,
)

from mcp_harness.contract.tasks import Subscription, Unconfirmed

RETRY_INTERVAL_SECONDS: Final = 1.0
ACTIVATION_POLL_SECONDS: Final = 0.01
GAP_POLL_SECONDS: Final = 1.0

PROTOCOL_ERROR: Final[type[Exception]] = MCPError
"""What a request raises for an error response, a timeout or a closed connection.

The MCP SDK's protocol error, as a type the strict modules can name.
"""

type Sleep = Callable[[float], Awaitable[None]]
CLOSED_MESSAGE: Final = "Connection closed"
"""What the SDK answers a request that was open when its connection closed."""

ERROR_RESPONSE_MESSAGE: Final = "Server returned an error response"
"""What the SDK answers a request whose HTTP error status had no JSON-RPC body."""

NOT_FOUND_RESPONSES: Final = (
    (INVALID_REQUEST, "Session terminated"),
    (METHOD_NOT_FOUND, "Not Found"),
)
"""What the SDK answers a request whose HTTP 404 had no JSON-RPC body."""

MCP_ERROR: Final[type[MCPError]] = MCPError

CONNECT_FAILURES: Final = (
    "Client failed to connect",
    "Failed to initialize server session",
)
"""How FastMCP's `RuntimeError` begins for a failed connect or a timed-out handshake."""

LOST_ERRORS: Final = (
    RuntimeError,
    httpx2.TransportError,
    httpx2.HTTPStatusError,
    PROTOCOL_ERROR,
)
"""What a client raises when it connects to, or leaves, a server that is gone."""


class RequestPolicy(Enum):
    """Which failures can signal a lost request on a borrowed client."""

    SDK_ERRORS = auto()
    ANY_EXCEPTION = auto()
    PROTOCOL_ANSWERS_ONLY = auto()


class UnavailableError(Exception):
    """The MCP server stayed unreachable for every allowed attempt."""


@final
class _LostError(UnavailableError):
    """An operation lost its client."""

    def __init__(self, error: Exception) -> None:
        super().__init__()
        self.error = error


type Opened[TransportT: ClientTransport] = tuple[Client[TransportT], EventSubscription]


@final
class Feed[TransportT: ClientTransport]:
    """The occurrences of one event type, continuing from a cursor after a loss.

    Iterating again after `UnavailableError` continues from the last occurrence.
    A stream that ends or raises a `RuntimeError` while its client is connected
    is a loss too, continued after one `RETRY_INTERVAL_SECONDS` pause.
    """

    def __init__(
        self,
        open_from: Callable[[str | None], Awaitable[Opened[TransportT]]],
        lost: Callable[[Client[TransportT], Exception | None], Awaitable[bool]],
        sleep: Sleep,
        cursor: str | None,
    ) -> None:
        """Follow from `cursor`, subscribing with `open_from`."""
        self._open_from = open_from
        self._lost = lost
        self._sleep = sleep
        self._cursor = cursor
        self._subscription: EventSubscription | None = None

    async def wait_active(self) -> None:
        """Wait until the feed has a stream open that the server has activated."""
        while True:
            subscription = self._subscription
            if subscription is not None and not isinstance(
                subscription.cursor, Unconfirmed | None
            ):
                return
            await asyncio.sleep(ACTIVATION_POLL_SECONDS)

    async def __aiter__(self) -> AsyncGenerator[EventOccurrence]:
        """Yield the occurrences as they arrive.

        Raises:
            UnavailableError: The server was lost.
        """
        while True:
            client, subscription = await self._open_from(self._cursor)
            async with aclosing(self._drained(client, subscription)) as drained:
                async for occurrence in drained:
                    yield occurrence
            if not await self._lost(client, None):
                await self._resubscribe(subscription)

    async def _drained(
        self, client: Client[TransportT], subscription: EventSubscription
    ) -> AsyncGenerator[EventOccurrence]:
        """Yield the subscription's occurrences; a failure of a live client raises.

        The subscription is the feed's open stream only while it is drained, not
        while a loss is recovered from.

        Only a `RuntimeError` of the stream, which includes a backlog overflow, is
        a drop to resume from; a protocol error is the server's answer and ends
        the iteration with it.
        """
        self._subscription = subscription
        watching = asyncio.create_task(self._watch_gaps(subscription))
        try:
            try:
                async with aclosing(aiter(subscription)) as occurrences:
                    async for occurrence in occurrences:
                        yield occurrence
            finally:
                self._subscription = None
                _ = watching.cancel()
                self._report_gap(subscription)
        except Exception as error:
            if await self._lost(client, error):
                return
            if not isinstance(error, RuntimeError):
                raise
            logfire.exception(
                "event stream failed {event_type}", event_type=subscription.name
            )
        finally:
            self._cursor = subscription.cursor or self._cursor

    async def _watch_gaps(self, subscription: EventSubscription) -> None:
        """Report gaps while the stream is open, which may yield no event."""
        while True:
            await asyncio.sleep(GAP_POLL_SECONDS)
            self._report_gap(subscription)

    @staticmethod
    def _report_gap(subscription: EventSubscription) -> None:
        """Log a gap the server signalled, once: the SDK leaves the flag set."""
        if not subscription.truncated:
            return
        subscription.truncated = False
        logfire.warning(
            "event stream has a gap {event_type}", event_type=subscription.name
        )

    async def _resubscribe(self, subscription: EventSubscription) -> None:
        """Pause, then let the loop subscribe again from the cursor."""
        logfire.warning(
            "resubscribing to {event_type} from {cursor}",
            event_type=subscription.name,
            cursor=self._cursor,
        )
        await self._sleep(RETRY_INTERVAL_SECONDS)


@final
class Session[TransportT: ClientTransport]:
    """The client of one MCP server, replaced by a fresh one after it was lost.

    A client that lost its server never recovers, so the next call reconnects.
    """

    def __init__(
        self,
        connect: Callable[[], AbstractAsyncContextManager[Client[TransportT]]],
        *,
        attempts: int,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        """Connect with `connect`, trying up to `attempts` times each round."""
        self._connect = connect
        self._attempts = attempts
        self._sleep = sleep
        self._stack = AsyncExitStack()
        self._client: Client[TransportT] | None = None
        self._reconnecting: asyncio.Task[Client[TransportT]] | None = None

    @staticmethod
    def http(
        url: str, *extensions: ClientExtension, timeout: float | None = None
    ) -> AbstractAsyncContextManager[Client[StreamableHttpTransport]]:
        """Connect a Streamable HTTP client with `extensions`.

        `timeout` bounds every request and the handshake, in seconds; without
        one, neither is bounded.
        """
        client = Client(
            StreamableHttpTransport(url),
            extensions=extensions,
            timeout=timeout,
            init_timeout=timeout,
        )
        return Session._entered(client)

    @staticmethod
    @asynccontextmanager
    async def connected[T](
        connection: AbstractAsyncContextManager[T],
    ) -> AsyncGenerator[None]:
        """Hold `connection` open for one run.

        A connect or handshake that fails because the server is gone is
        `UnavailableError`. Leaving a connection the server cut raises too, and by
        then the run's outcome is decided, so a loss on exit is dropped.
        """
        try:
            _ = await connection.__aenter__()
        except LOST_ERRORS as error:
            raise UnavailableError from error
        try:
            yield
        finally:
            with suppress(*LOST_ERRORS):
                _ = await connection.__aexit__(None, None, None)

    @staticmethod
    @contextmanager
    def request[T: ClientTransport](
        client: Client[T], policy: RequestPolicy = RequestPolicy.SDK_ERRORS
    ) -> Generator[None]:
        """Run one request without reconnecting or retrying.

        SDK failures become UnavailableError on disconnect or transport loss.
        ANY_EXCEPTION checks for a disconnect on other exceptions too.
        PROTOCOL_ANSWERS_ONLY treats every non-protocol SDK failure as a loss.
        """
        failures = Exception if policy is RequestPolicy.ANY_EXCEPTION else LOST_ERRORS
        try:
            yield
        except failures as error:
            if policy is RequestPolicy.PROTOCOL_ANSWERS_ONLY and not isinstance(
                error, PROTOCOL_ERROR
            ):
                raise UnavailableError from error
            if not Session._is_loss(client, error):
                raise
            raise UnavailableError from error

    @staticmethod
    def _is_loss[T: ClientTransport](client: Client[T], error: Exception) -> bool:
        """Some failures leave only a disconnected client as evidence of loss."""
        if not client.is_connected():
            return True
        if isinstance(error, PROTOCOL_ERROR):
            return (
                Session._closed(error)
                or Session._timed_out(error)
                or Session._error_response(error)
                or Session._not_found_response(error)
            )
        if isinstance(error, RuntimeError):
            return str(error).startswith(CONNECT_FAILURES)
        return isinstance(error, httpx2.TransportError | httpx2.HTTPStatusError)

    @staticmethod
    def _closed(error: BaseException | None) -> bool:
        return isinstance(error, PROTOCOL_ERROR) and str(error) == CLOSED_MESSAGE

    @staticmethod
    def _timed_out(error: BaseException | None) -> bool:
        return isinstance(error, MCP_ERROR) and error.code == REQUEST_TIMEOUT

    @staticmethod
    def _error_response(error: BaseException) -> bool:
        return (
            isinstance(error, MCP_ERROR)
            and error.code == INTERNAL_ERROR
            and str(error) == ERROR_RESPONSE_MESSAGE
        )

    @staticmethod
    def _not_found_response(error: BaseException) -> bool:
        return (
            isinstance(error, MCP_ERROR)
            and (error.code, str(error)) in NOT_FOUND_RESPONSES
        )

    @staticmethod
    @asynccontextmanager
    async def _entered(
        client: Client[StreamableHttpTransport],
    ) -> AsyncGenerator[Client[StreamableHttpTransport]]:
        async with client:
            yield client

    async def __aenter__(self) -> Self:
        """Make the first connection.

        Raises:
            UnavailableError: No attempt connected.
        """
        self._client, _attempt = await self._enter()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the session."""
        await self.aclose()

    async def aclose(self) -> None:
        """Stop reconnecting and close the client, even one whose server is gone."""
        if self._reconnecting is not None:
            _ = self._reconnecting.cancel()
            await self._settle(self._reconnecting)
        await self._close_client()

    async def call[ResultT](
        self, operation: Callable[[Client[TransportT]], Awaitable[ResultT]]
    ) -> ResultT:
        """Run `operation` on a connected client, replacing a lost one first.

        An operation that loses its client runs once more on a new one. A
        `ToolError` is the server's answer and passes through, as does any error
        raised while the client stays connected.

        Raises:
            UnavailableError: No client could connect, or the new one was lost too.
        """
        client = await self._live_client()
        try:
            return await operation(client)
        except ToolError:
            raise
        except Exception as error:
            if not await self._request_lost(client, error):
                raise
        return await self._rerun(operation)

    async def repeat[ResultT](
        self,
        operation: Callable[[Client[TransportT]], Awaitable[ResultT]],
        *,
        lost: Callable[[Exception], None],
    ) -> ResultT:
        """Run `operation` until it returns, on a new client after each loss.

        `lost` is called with the error of each loss before the replacement is
        used. A call that loses as many clients in a row as the session has
        connect attempts gives up; each call starts with the full budget. A
        `ToolError` is the server's answer and passes through, as does any error
        raised while the client stays connected.

        Raises:
            UnavailableError: No client could connect, or the budget of losses is
                spent.
        """
        losses = 0
        while True:
            try:
                return await self._run(await self._live_client(), operation)
            except _LostError as loss:
                lost(loss.error)
                losses += 1
                if losses >= self._attempts:
                    msg = f"the MCP server was lost {losses} times in a row"
                    raise UnavailableError(msg) from loss.error

    async def once[ResultT](
        self,
        operation: Callable[[Client[TransportT]], Awaitable[ResultT]],
        *,
        deadline: float,
    ) -> ResultT:
        """Wait for a live client and run `operation` once, within `deadline` seconds.

        A `ToolError` is the server's answer and passes through, as does any error
        raised while the client stays connected. A lost client is replaced by the
        next caller, not rerun. A reconnect still running at the deadline goes on
        for the others, and an operation still running is cancelled without
        marking its client lost.

        Raises:
            UnavailableError: The client was lost or the deadline passed.
        """
        scope = asyncio.timeout(deadline)
        try:
            async with scope:
                return await self._run(await self._live_client(), operation)
        except TimeoutError as error:
            if not scope.expired():
                raise
            raise UnavailableError from error

    async def follow(self, event_type: str) -> Feed[TransportT]:
        """Follow `event_type` from the server's position now.

        The position is taken before this returns, so no event after the call is
        missed even if the iteration starts later.

        Raises:
            UnavailableError: No client could connect, or the new one was lost too.
        """
        cursor = await self.call(partial(self._position, event_type))
        return Feed(
            partial(self._open, event_type),
            self._lost,
            self._sleep,
            cursor,
        )

    async def _open(self, event_type: str, cursor: str | None) -> Opened[TransportT]:
        return await self.call(partial(self._subscribed, event_type, cursor))

    @staticmethod
    async def _subscribed(
        event_type: str, cursor: str | None, client: Client[TransportT]
    ) -> Opened[TransportT]:
        """Subscribe on `client`; nothing is sent until the stream is iterated."""
        return (client, Subscription.open(client, event_type, cursor=cursor))

    @staticmethod
    async def _position(event_type: str, client: Client[TransportT]) -> str | None:
        """The server's position in `event_type` now, as `client` sees it.

        Polling without a cursor returns no events, only the position.
        `poll_events_mcp` takes an unparameterized `Client`, which strict type
        checking rejects, so this sends the same request through the session.
        """
        request = models.PollEventsRequest(
            params=models.PollEventsParams(name=event_type)
        )
        position = await client.session.send_request(request, models.PollEventsResult)
        return position.cursor

    async def _run[ResultT](
        self,
        client: Client[TransportT],
        operation: Callable[[Client[TransportT]], Awaitable[ResultT]],
    ) -> ResultT:
        """Run `operation` once on `client`; losing the client raises `_LostError`."""
        try:
            return await operation(client)
        except ToolError:
            raise
        except Exception as error:
            if not await self._request_lost(client, error):
                raise
            raise _LostError(error) from error

    async def _rerun[ResultT](
        self, operation: Callable[[Client[TransportT]], Awaitable[ResultT]]
    ) -> ResultT:
        client = await self._live_client()
        try:
            return await operation(client)
        except ToolError:
            raise
        except Exception as error:
            if not await self._request_lost(client, error):
                raise
            raise UnavailableError from error

    async def _request_lost(self, client: Client[TransportT], error: Exception) -> bool:
        """Whether a request on `client` lost its server, given the `error` it raised.

        A request that fails because the connection was lost is a loss even
        when the client has not noticed it yet; the client is then closed.
        """
        return await self._marked(client, lost=Session._is_loss(client, error))

    async def _lost(self, client: Client[TransportT], error: Exception | None) -> bool:
        """Whether an event stream's `client` has lost its server, given its `error`.

        Only a closed connection or a request timeout counts: an error response
        is the server's answer to the stream, which it would give every new
        subscription too.
        """
        return await self._marked(
            client,
            lost=not client.is_connected()
            or Session._closed(error)
            or Session._timed_out(error),
        )

    async def _marked(self, client: Client[TransportT], *, lost: bool) -> bool:
        """Close `client` when it is the session's and `lost`; return `lost`."""
        if lost and client is self._client:
            await self._mark_lost()
        return lost

    @staticmethod
    def _retrieved(task: asyncio.Task[Client[TransportT]]) -> None:
        """Read the error of a finished reconnect, which nobody may be awaiting."""
        _ = task.cancelled() or task.exception()

    @staticmethod
    async def _settle[ResultT](task: asyncio.Task[ResultT]) -> None:
        """Wait until `task` is done, without raising its error or cancelling it."""
        _done, _pending = await asyncio.wait([task])

    async def _close_client(self) -> None:
        """Close the client, whose server may be gone.

        `suppress` also removes these errors from an exception group.
        """
        stack, self._stack = self._stack, AsyncExitStack()
        self._client = None
        with suppress(*LOST_ERRORS):
            await stack.aclose()

    async def _enter(self) -> tuple[Client[TransportT], int]:
        """Connect until it succeeds; return the client and its attempt.

        `suppress` also removes the connection errors from an exception group.

        Raises:
            UnavailableError: Every allowed attempt failed.
        """
        for attempt in range(1, self._attempts + 1):
            with suppress(*LOST_ERRORS):
                client = await self._stack.enter_async_context(self._connect())
                return client, attempt
            logfire.warning(
                "connection attempt {attempt} of {attempts} failed",
                attempt=attempt,
                attempts=self._attempts,
            )
            if attempt < self._attempts:
                await self._sleep(RETRY_INTERVAL_SECONDS)
        msg = f"could not connect to the MCP server after {self._attempts} attempts"
        raise UnavailableError(msg)

    async def _live_client(self) -> Client[TransportT]:
        """The connected client, awaiting a reconnect when there is none.

        One reconnect runs per outage episode, whoever notices it first. A
        cancelled caller stops waiting; the reconnect goes on for the others.
        A reconnect cancelled meanwhile means the session was closed.
        """
        if self._client is not None and self._client.is_connected():
            return self._client
        reconnecting = self._reconnecting
        if reconnecting is None or reconnecting.done():
            reconnecting = asyncio.create_task(self._reconnect())
            reconnecting.add_done_callback(self._retrieved)
            self._reconnecting = reconnecting
        await self._settle(reconnecting)
        if reconnecting.cancelled():
            raise UnavailableError
        return reconnecting.result()

    async def _reconnect(self) -> Client[TransportT]:
        """Open a new client in place of the lost one."""
        await self._mark_lost()
        self._client, attempt = await self._enter()
        logfire.info("MCP connection reopened", attempt=attempt)
        return self._client

    async def _mark_lost(self) -> None:
        """Log the loss and close the client, once until the next reconnect."""
        if self._client is None:
            return
        logfire.warning("MCP connection lost")
        await self._close_client()
