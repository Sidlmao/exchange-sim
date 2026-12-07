"""Low-level async client: one TCP connection speaking the exchange protocol."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator

from exsim.engine.types import OrderType, Side
from exsim.protocol.framing import encode_frame, read_frame
from exsim.protocol.messages import (
    Cancel,
    CancelAll,
    ClientMessage,
    Error,
    Hello,
    NewOrder,
    ServerMessage,
    Welcome,
    parse_server_message,
    to_wire,
)


class ConnectionRejectedError(Exception):
    """The server refused the ``hello``."""

    def __init__(self, error: Error) -> None:
        super().__init__(f"{error.reason}: {error.detail}")
        self.error = error


class ExchangeClient:
    """A connected, authenticated session.

    Sending is synchronous: frames are written to the transport buffer immediately and
    flushed by ``flush()`` (or by the event loop as the socket allows). That keeps order entry
    callable from plain, non-async bot callbacks.
    """

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, welcome: Welcome
    ) -> None:
        self._reader = reader
        self._writer = writer
        self.welcome = welcome

    @classmethod
    async def connect(
        cls, host: str, port: int, name: str, token: str | None = None, timeout: float = 5.0
    ) -> ExchangeClient:
        """Open a connection and authenticate. Raises ``ConnectionRejectedError`` on refusal."""
        reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout)
        try:
            writer.write(encode_frame(to_wire(Hello(name, token))))
            payload = await asyncio.wait_for(read_frame(reader), timeout)
            if payload is None:
                raise ConnectionError("server closed the connection during hello")
            reply = parse_server_message(payload)
            if isinstance(reply, Error):
                raise ConnectionRejectedError(reply)
            if not isinstance(reply, Welcome):
                raise ConnectionError(f"expected welcome, got {reply.TYPE}")
        except BaseException:
            writer.close()
            raise
        return cls(reader, writer, reply)

    def send(self, message: ClientMessage) -> None:
        """Queue a message for sending."""
        self._writer.write(encode_frame(to_wire(message)))

    def new_order(
        self,
        client_order_id: int,
        side: Side,
        quantity: int,
        price: int | None = None,
    ) -> None:
        """Send a limit order (``price`` given) or a market order (``price`` is ``None``)."""
        order_type = OrderType.MARKET if price is None else OrderType.LIMIT
        self.send(NewOrder(client_order_id, side, order_type, quantity, price))

    def cancel(self, client_order_id: int) -> None:
        """Request cancellation of a live order."""
        self.send(Cancel(client_order_id))

    def cancel_all(self) -> None:
        """Request cancellation of all live orders."""
        self.send(CancelAll())

    async def flush(self) -> None:
        """Wait until the transport buffer has drained to the socket."""
        await self._writer.drain()

    async def recv(self) -> ServerMessage | None:
        """Next message from the server, or ``None`` when the connection closes."""
        payload = await read_frame(self._reader)
        return None if payload is None else parse_server_message(payload)

    async def messages(self) -> AsyncIterator[ServerMessage]:
        """Iterate over server messages until the connection closes."""
        while (message := await self.recv()) is not None:
            yield message

    async def close(self) -> None:
        """Close the connection."""
        self._writer.close()
        with contextlib.suppress(ConnectionError):
            await self._writer.wait_closed()
