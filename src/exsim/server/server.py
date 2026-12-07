"""asyncio TCP front end for ``Exchange``.

Concurrency model: everything runs on one event loop thread. Each connection has a reader
task (parse frame -> ``Exchange`` -> enqueue replies) and a writer task (drain its queue to
the socket). ``Exchange`` calls are synchronous and never await, so each client message is
processed atomically with respect to every other client: no locks are needed, and the order
in which the loop runs handlers *is* the exchange's sequencing.

Outbound messages go into a bounded per-connection buffer, with consecutive top-of-book
updates conflated (see ``ClientConnection``). If a client stops reading and its buffer
fills anyway, it is disconnected as a slow consumer instead of blocking the matching loop
or growing memory without bound.

Teardown rules (each one closes a way a misbehaving peer could leak or hang the server):

* A connection stays in ``_connections`` until its handler has fully finished, so ``stop()``
  can always find and abort it.
* A graceful close gives the writer ``close_timeout`` seconds to flush; a peer that is not
  reading cannot hold the connection open past that.
* An aborted or cancelled writer aborts the transport rather than waiting for a flush that
  may never happen.
* When a bot's session ends for any reason, its resting orders are cancelled *immediately*,
  before any other client's message is processed.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from dataclasses import dataclass, field

from exsim.protocol.framing import FrameError, PayloadError, encode_frame, read_frame
from exsim.protocol.messages import (
    BookUpdate,
    Error,
    Hello,
    MessageError,
    Reject,
    RejectCode,
    ServerMessage,
    parse_client_message,
    to_wire,
)
from exsim.server.exchange import BROADCAST, AuthError, Exchange, Outbox

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ServerConfig:
    """Network-level settings."""

    host: str = "127.0.0.1"
    port: int = 7001
    """TCP port; 0 picks a free port (see ``ExchangeServer.port``)."""
    hello_timeout: float = 5.0
    """Seconds a new connection has to send ``hello``."""
    outbound_queue_size: int = 10_000
    """Frames buffered per client before it is dropped as a slow consumer. Consecutive book
    updates are conflated into one slot; every other message takes a slot."""
    close_timeout: float = 1.0
    """Seconds a closing connection gets to flush queued frames before it is aborted."""
    max_connections: int = 256
    """Connections (authenticated or not) beyond this are refused."""
    max_pending_handshakes: int = 64
    """Connections still waiting to complete ``hello``. When a new one would exceed this, the
    *oldest* pending connection is evicted (not the newcomer).

    A real bot sends ``hello`` immediately and completes in well under a millisecond, while
    an idle socket just sits there; evicting the oldest means idle sockets are the ones that
    lose. Refusing the newest instead would let a full pool of idle sockets lock every bot
    out (the first version did exactly that)."""


@dataclass(eq=False, slots=True)
class ClientConnection:
    """Server-side state for one TCP connection, including its outbound buffer.

    Outbound frames wait in ``frames`` until the writer task flushes them. Consecutive
    top-of-book updates are *conflated*: if the newest queued frame is a book update and
    another arrives, it replaces the queued one, because only the latest top of book
    matters. A client that falls behind therefore sees fewer book updates (with gaps in
    ``seq``) instead of being disconnected, and a bot flooding place/cancel pairs can't
    use the book fan-out to push slower bots over their limit. Everything else (acks,
    fills, trades) is always delivered, in order.
    """

    writer: asyncio.StreamWriter
    limit: int
    name: str | None = None
    closing: bool = False
    flush_then_close: bool = False
    writer_task: asyncio.Task[None] | None = field(default=None, repr=False)
    frames: deque[bytes] = field(default_factory=deque, repr=False)
    last_is_book: bool = False
    wake: asyncio.Event = field(default_factory=asyncio.Event, repr=False)

    def send(self, frame: bytes, *, book: bool = False) -> bool:
        """Queue a frame. Returns ``False`` if the client is too slow and must be dropped."""
        if self.closing:
            return True
        if book and self.last_is_book and self.frames:
            self.frames[-1] = frame
            return True
        if len(self.frames) >= self.limit:
            return False
        self.frames.append(frame)
        self.last_is_book = book
        self.wake.set()
        return True


class _HandshakeError(Exception):
    def __init__(self, code: RejectCode, detail: str) -> None:
        super().__init__(detail)
        self.error = Error(code, detail)


class ExchangeServer:
    """Accepts bot connections and routes messages to and from an ``Exchange``."""

    def __init__(self, exchange: Exchange, config: ServerConfig | None = None) -> None:
        self.exchange = exchange
        self.config = config or ServerConfig()
        self._server: asyncio.Server | None = None
        self._connections: set[ClientConnection] = set()
        self._by_name: dict[str, ClientConnection] = {}
        self._handlers: set[asyncio.Task[None]] = set()
        self._pending: dict[ClientConnection, None] = {}  # insertion ordered: oldest first
        self.messages_in = 0

    # ----------------------------------------------------------------------------------
    # Lifecycle
    # ----------------------------------------------------------------------------------

    async def start(self) -> None:
        """Bind and start accepting connections."""
        self._server = await asyncio.start_server(
            self._on_connect, self.config.host, self.config.port
        )

    @property
    def port(self) -> int:
        """The bound port (useful when configured with port 0)."""
        if self._server is None:
            raise RuntimeError("server not started")
        port: int = self._server.sockets[0].getsockname()[1]
        return port

    async def stop(self, grace: float = 1.0) -> None:
        """Stop accepting and close every connection.

        Connections get ``grace`` seconds to flush queued messages; any still open after
        that (e.g. a peer that stopped reading) are aborted.
        """
        if self._server is not None:
            self._server.close()
        # Let connections accepted just before close() start their handlers, so they are
        # registered below rather than left running unseen.
        await asyncio.sleep(0)
        for conn in list(self._connections):
            self._close(conn)
        if self._handlers:
            await asyncio.wait(list(self._handlers), timeout=grace)
        for conn in list(self._connections):
            self._abort(conn)
        for task in list(self._handlers):
            task.cancel()
        if self._handlers:
            await asyncio.gather(*self._handlers, return_exceptions=True)
        if self._server is not None:
            await self._server.wait_closed()
            self._server = None

    def open_session(self) -> None:
        """Open trading and notify connected bots."""
        self.dispatch(self.exchange.open_session())

    def close_session(self) -> None:
        """Close trading (cancelling all resting orders) and notify connected bots."""
        self.dispatch(self.exchange.close_session())

    @property
    def connected_bots(self) -> list[str]:
        """Names of authenticated, connected bots."""
        return sorted(self._by_name)

    @property
    def connection_count(self) -> int:
        """Open TCP connections, including unauthenticated and closing ones."""
        return len(self._connections)

    # ----------------------------------------------------------------------------------
    # Outbound
    # ----------------------------------------------------------------------------------

    def dispatch(self, outbox: Outbox) -> None:
        """Deliver an outbox. Broadcast frames are encoded once and shared by all clients."""
        slow: list[ClientConnection] = []
        for recipient, message in outbox:
            frame = encode_frame(to_wire(message))
            book = isinstance(message, BookUpdate)
            if recipient is BROADCAST:
                targets = list(self._by_name.values())
            else:
                conn = self._by_name.get(recipient)
                targets = [] if conn is None else [conn]
            for conn in targets:
                if not conn.send(frame, book=book):
                    slow.append(conn)
        for conn in slow:
            self._drop_slow(conn)

    def _send(self, conn: ClientConnection, message: ServerMessage) -> None:
        if not conn.send(encode_frame(to_wire(message))):
            self._drop_slow(conn)

    def _drop_slow(self, conn: ClientConnection) -> None:
        """Disconnect a client whose queue is full.

        No ``error`` frame is sent: the client is not reading, so it could not receive one.
        Its orders are cancelled now, so nobody trades against quotes it can't manage.
        """
        if conn.closing:
            return
        log.info("dropping slow consumer %s", conn.name)
        self._end_session(conn)
        self._abort(conn)

    def _fail(self, conn: ClientConnection, error: Error) -> None:
        """Send a fatal error (best effort), then close after flushing."""
        if conn.closing:
            return
        conn.send(encode_frame(to_wire(error)))
        log.info("closing %s: %s", conn.name or "<unauthenticated>", error.detail)
        self._close(conn)

    def _end_session(self, conn: ClientConnection) -> None:
        """Log the bot out and cancel its orders. Safe to call more than once."""
        name = conn.name
        if name is not None and self._by_name.get(name) is conn:
            del self._by_name[name]
            self.dispatch(self.exchange.disconnect(name))

    def _close(self, conn: ClientConnection) -> None:
        """Close after the writer flushes what is already queued."""
        if conn.closing:
            return
        conn.closing = True
        conn.flush_then_close = True
        conn.wake.set()
        self._pending.pop(conn, None)  # closing connections don't occupy a handshake slot

    def _abort(self, conn: ClientConnection) -> None:
        """Drop the connection now, discarding anything queued."""
        conn.closing = True
        self._pending.pop(conn, None)
        conn.writer.transport.abort()
        if conn.writer_task is not None:
            conn.writer_task.cancel()

    async def _write_loop(self, conn: ClientConnection) -> None:
        writer = conn.writer
        graceful = False
        try:
            while True:
                await conn.wake.wait()
                conn.wake.clear()
                if conn.frames:
                    # Everything queued goes out as one write + one drain.
                    writer.writelines(conn.frames)
                    conn.frames.clear()
                    conn.last_is_book = False
                if conn.flush_then_close:
                    graceful = True
                    break
                await writer.drain()
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            if graceful:
                writer.close()
                try:
                    await asyncio.wait_for(writer.wait_closed(), self.config.close_timeout)
                except (TimeoutError, ConnectionError, asyncio.CancelledError):
                    writer.transport.abort()
            else:
                writer.transport.abort()

    async def _finish_writer(self, conn: ClientConnection) -> None:
        """Wait for the writer to flush and exit; abort it if that takes too long."""
        task = conn.writer_task
        if task is None:
            return
        _, pending = await asyncio.wait({task}, timeout=self.config.close_timeout)
        if pending:
            self._abort(conn)
            await asyncio.wait({task})

    # ----------------------------------------------------------------------------------
    # Inbound
    # ----------------------------------------------------------------------------------

    async def _on_connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._handlers.add(task)
        conn = ClientConnection(writer, self.config.outbound_queue_size)
        conn.writer_task = asyncio.create_task(self._write_loop(conn))
        self._connections.add(conn)
        try:
            if len(self._connections) > self.config.max_connections:
                self._fail(conn, Error(RejectCode.SERVER_FULL, "too many connections"))
            else:
                self._pending[conn] = None
                if len(self._pending) > self.config.max_pending_handshakes:
                    oldest = next(iter(self._pending))
                    self._fail(
                        oldest,
                        Error(RejectCode.SERVER_FULL, "evicted: too many pending handshakes"),
                    )
                if not conn.closing and await self._authenticate(conn, reader):
                    await self._serve(conn, reader)
        except FrameError as exc:
            # Framing is broken, so the stream can't be resynchronised: report and close.
            self._fail(conn, Error(RejectCode.INVALID_MESSAGE, str(exc)))
        except ConnectionError as exc:
            log.info("connection %s dropped: %s", conn.name, exc)
        except asyncio.CancelledError:
            pass
        finally:
            try:
                self._end_session(conn)
                self._close(conn)
                await self._finish_writer(conn)
            finally:
                self._connections.discard(conn)
                self._pending.pop(conn, None)
                self._handlers.discard(task)

    async def _authenticate(self, conn: ClientConnection, reader: asyncio.StreamReader) -> bool:
        """Run the hello handshake. Returns ``False`` if the connection should end."""
        try:
            hello = await self._read_hello(reader)
            if hello is None or conn.closing:  # closing: e.g. evicted while hello was in flight
                return False
            welcome = self.exchange.connect(hello.name, hello.token)
        except _HandshakeError as exc:
            self._fail(conn, exc.error)
            return False
        except AuthError as exc:
            self._fail(conn, Error(exc.code, exc.detail))
            return False
        conn.name = hello.name
        self._by_name[hello.name] = conn
        self._pending.pop(conn, None)
        self._send(conn, welcome)
        self._send(conn, self.exchange.book_snapshot())
        return True

    async def _read_hello(self, reader: asyncio.StreamReader) -> Hello | None:
        """Read the first frame and require it to be a valid ``hello``.

        Returns ``None`` on a clean EOF; raises ``_HandshakeError`` for anything else wrong.
        """
        try:
            payload = await asyncio.wait_for(read_frame(reader), self.config.hello_timeout)
        except TimeoutError:
            raise _HandshakeError(RejectCode.NOT_AUTHENTICATED, "no hello received") from None
        except PayloadError as exc:
            raise _HandshakeError(RejectCode.INVALID_MESSAGE, str(exc)) from None
        if payload is None:
            return None
        try:
            message = parse_client_message(payload)
        except MessageError as exc:
            raise _HandshakeError(RejectCode.INVALID_MESSAGE, exc.reason) from None
        if not isinstance(message, Hello):
            raise _HandshakeError(RejectCode.NOT_AUTHENTICATED, "first message must be hello")
        return message

    async def _serve(self, conn: ClientConnection, reader: asyncio.StreamReader) -> None:
        name = conn.name
        assert name is not None
        while not conn.closing:
            # readexactly() does not yield when data is already buffered, so a client that
            # pipelines thousands of frames (valid or not) could otherwise monopolise the
            # loop. Yielding once per frame, on every path, gives connections a fair turn.
            await asyncio.sleep(0)
            try:
                payload = await read_frame(reader)
            except PayloadError as exc:
                self.messages_in += 1
                self._send(conn, Reject(RejectCode.INVALID_MESSAGE, str(exc)))
                continue
            if payload is None:
                return
            # The connection may have been dropped (e.g. as a slow consumer by another
            # client's broadcast) while we awaited; frames still buffered from it must not
            # reach the exchange, which may by now have a new session under this name.
            if conn.closing or self._by_name.get(name) is not conn:
                return
            self.messages_in += 1
            try:
                message = parse_client_message(payload)
            except MessageError as exc:
                self._send(
                    conn, Reject(RejectCode.INVALID_MESSAGE, exc.reason, exc.client_order_id)
                )
                continue
            if isinstance(message, Hello):
                self._send(conn, Reject(RejectCode.ALREADY_AUTHENTICATED, "already authenticated"))
                continue
            self.dispatch(self.exchange.handle(name, message))
