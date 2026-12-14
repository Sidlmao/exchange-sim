"""End-to-end tests of the TCP server over real localhost sockets."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import socket
import struct
from collections.abc import AsyncIterator
from typing import Any

import pytest

from exsim.engine import OrderType, Side
from exsim.protocol.framing import FrameError, encode_frame, read_frame
from exsim.protocol.messages import NewOrder, SessionState
from exsim.server.exchange import Exchange, ExchangeConfig
from exsim.server.server import ClientConnection, ExchangeServer, ServerConfig

TIMEOUT = 2.0
SMALL_BUFFER = 8192


class RawClient:
    """Minimal test client speaking the wire protocol directly."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader, self.writer = reader, writer

    @classmethod
    async def connect(cls, port: int, limit: int = 2**16) -> RawClient:
        reader, writer = await asyncio.open_connection("127.0.0.1", port, limit=limit)
        return cls(reader, writer)

    @classmethod
    async def connect_stalled(cls, srv: ExchangeServer, name: str) -> RawClient:
        """Log in as ``name`` with tiny buffers everywhere, for a client that stops reading.

        Kernel socket buffers are pinned on both ends: Linux otherwise grows them to several
        MB on loopback, so backpressure would reach the server only after a flood whose size
        depends on the OS (macOS's defaults are small, which hid this).
        """
        sock = socket.socket()
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, SMALL_BUFFER)  # before connect
        sock.setblocking(False)
        await asyncio.get_running_loop().sock_connect(sock, ("127.0.0.1", srv.port))
        reader, writer = await asyncio.open_connection(sock=sock, limit=1024)
        self = cls(reader, writer)
        await self.hello(name)
        server_side = srv._by_name[name].writer.get_extra_info("socket")
        server_side.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, SMALL_BUFFER)
        return self

    async def send(self, payload: dict[str, Any]) -> None:
        self.writer.write(encode_frame(payload))
        await self.writer.drain()
        # drain() returns without yielding unless the transport is backed up, so a loop of
        # sends could otherwise finish before the server (same event loop) runs at all.
        await asyncio.sleep(0)

    async def recv(self) -> dict[str, Any] | None:
        return await asyncio.wait_for(read_frame(self.reader), TIMEOUT)

    async def recv_type(self, type_: str) -> dict[str, Any]:
        """Read until a message of ``type_`` arrives (skipping market data etc.)."""
        while True:
            msg = await self.recv()
            assert msg is not None, f"connection closed while waiting for {type_}"
            if msg["type"] == type_:
                return msg

    async def hello(self, name: str) -> dict[str, Any]:
        await self.send({"type": "hello", "name": name})
        welcome = await self.recv()
        assert welcome is not None
        assert welcome["type"] == "welcome", welcome
        snapshot = await self.recv()
        assert snapshot is not None
        assert snapshot["type"] == "book"
        return welcome

    async def order(
        self, coid: int, side: str, qty: int, price: int | None = None
    ) -> dict[str, Any]:
        msg: dict[str, Any] = {
            "type": "new_order",
            "client_order_id": coid,
            "side": side,
            "order_type": "market" if price is None else "limit",
            "quantity": qty,
        }
        if price is not None:
            msg["price"] = price
        await self.send(msg)
        return msg

    async def closed(self) -> bool:
        """True if the server closes the connection within TIMEOUT, False if it doesn't."""
        try:
            while (await self.recv()) is not None:
                pass
        except (ConnectionError, asyncio.IncompleteReadError, FrameError):
            return True
        except TimeoutError:
            return False
        return True

    async def close(self) -> None:
        self.writer.close()
        with contextlib.suppress(ConnectionError):
            await self.writer.wait_closed()


@pytest.fixture
async def server() -> AsyncIterator[ExchangeServer]:
    ex = Exchange(ExchangeConfig(position_limit=20, reference_price=100))
    srv = ExchangeServer(ex, ServerConfig(port=0, hello_timeout=0.5, outbound_queue_size=64))
    await srv.start()
    srv.open_session()
    yield srv
    await srv.stop()


async def client(server: ExchangeServer, name: str) -> RawClient:
    c = await RawClient.connect(server.port)
    await c.hello(name)
    return c


async def wait_until(cond: Any, timeout: float = TIMEOUT) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not cond():
        assert asyncio.get_running_loop().time() < deadline, "condition not met in time"
        await asyncio.sleep(0.01)


class TestHandshake:
    async def test_welcome_and_snapshot(self, server: ExchangeServer) -> None:
        c = await RawClient.connect(server.port)
        welcome = await c.hello("alice")
        assert welcome["position_limit"] == 20
        assert welcome["session_open"] is True
        assert server.connected_bots == ["alice"]
        await c.close()

    async def test_first_message_must_be_hello(self, server: ExchangeServer) -> None:
        c = await RawClient.connect(server.port)
        await c.send({"type": "cancel_all"})
        err = await c.recv()
        assert err == {
            "type": "error",
            "reason": "not_authenticated",
            "detail": "first message must be hello",
        }
        assert await c.closed()

    async def test_hello_timeout(self, server: ExchangeServer) -> None:
        c = await RawClient.connect(server.port)
        err = await c.recv()
        assert err is not None
        assert err["reason"] == "not_authenticated"
        assert await c.closed()

    async def test_duplicate_name_rejected_while_connected(self, server: ExchangeServer) -> None:
        a = await client(server, "alice")
        b = await RawClient.connect(server.port)
        await b.send({"type": "hello", "name": "alice"})
        err = await b.recv()
        assert err is not None
        assert err["reason"] == "name_in_use"
        assert await b.closed()
        await a.close()

    async def test_invalid_hello_payloads(self, server: ExchangeServer) -> None:
        for payload in ({"type": "hello", "name": "bad name"}, {"type": "hello"}):
            c = await RawClient.connect(server.port)
            await c.send(payload)
            err = await c.recv()
            assert err is not None
            assert err["reason"] == "invalid_message"
            await c.closed()

    async def test_non_json_hello(self, server: ExchangeServer) -> None:
        c = await RawClient.connect(server.port)
        c.writer.write(struct.pack(">I", 3) + b"xyz")
        err = await c.recv()
        assert err is not None
        assert err["reason"] == "invalid_message"
        assert await c.closed()

    async def test_second_hello_rejected_but_connection_kept(self, server: ExchangeServer) -> None:
        c = await client(server, "alice")
        await c.send({"type": "hello", "name": "alice"})
        rej = await c.recv_type("reject")
        assert rej["reason"] == "already_authenticated"
        await c.order(1, "buy", 1, 99)
        assert (await c.recv_type("ack"))["client_order_id"] == 1
        await c.close()


class TestTrading:
    async def test_order_fill_and_market_data(self, server: ExchangeServer) -> None:
        a = await client(server, "alice")
        b = await client(server, "bob")
        await a.order(1, "sell", 5, 101)
        assert await a.recv_type("ack") == {"type": "ack", "client_order_id": 1, "order_id": 1}
        book = await b.recv_type("book")
        assert (book["ask_price"], book["ask_quantity"]) == (101, 5)

        await b.order(7, "buy", 3)
        assert (await b.recv_type("ack"))["client_order_id"] == 7
        fill_b = await b.recv_type("fill")
        assert fill_b == {
            "type": "fill",
            "client_order_id": 7,
            "order_id": 2,
            "side": "buy",
            "price": 101,
            "quantity": 3,
            "remaining": 0,
            "position": 3,
            "cash": -303,
        }
        trade = await b.recv_type("trade")
        assert (trade["price"], trade["quantity"], trade["aggressor"]) == (101, 3, "buy")
        fill_a = await a.recv_type("fill")
        assert (fill_a["position"], fill_a["remaining"]) == (-3, 2)
        await a.close()
        await b.close()

    async def test_invalid_message_rejected_connection_kept(self, server: ExchangeServer) -> None:
        c = await client(server, "alice")
        await c.send({"type": "new_order", "client_order_id": 3, "side": "buy"})
        rej = await c.recv_type("reject")
        assert rej["reason"] == "invalid_message"
        assert rej["client_order_id"] == 3
        c.writer.write(struct.pack(">I", 2) + b"[]")
        rej = await c.recv_type("reject")
        assert rej["reason"] == "invalid_message"
        await c.order(4, "buy", 1, 99)
        assert (await c.recv_type("ack"))["client_order_id"] == 4
        await c.close()

    async def test_position_limit_reject(self, server: ExchangeServer) -> None:
        c = await client(server, "alice")
        await c.order(1, "buy", 21, 99)
        rej = await c.recv_type("reject")
        assert (rej["reason"], rej["client_order_id"]) == ("position_limit", 1)
        await c.close()

    async def test_disconnect_cancels_resting_orders(self, server: ExchangeServer) -> None:
        a = await client(server, "alice")
        b = await client(server, "bob")
        await a.order(1, "buy", 2, 99)
        await a.recv_type("ack")
        await b.recv_type("book")
        await a.close()
        book = await b.recv_type("book")
        assert book["bid_price"] is None
        assert len(server.exchange.engine) == 0
        await wait_until(lambda: server.connected_bots == ["bob"])
        await b.close()

    async def test_reconnect_after_disconnect(self, server: ExchangeServer) -> None:
        a = await client(server, "alice")
        await a.close()
        await wait_until(lambda: server.connected_bots == [])
        a2 = await RawClient.connect(server.port)
        welcome = await a2.hello("alice")
        assert welcome["name"] == "alice"
        await a2.close()

    async def test_session_close_broadcast(self, server: ExchangeServer) -> None:
        c = await client(server, "alice")
        await c.order(1, "buy", 1, 99)
        await c.recv_type("ack")
        server.close_session()
        assert (await c.recv_type("session"))["open"] is False
        assert (await c.recv_type("cancelled"))["client_order_id"] == 1
        await c.order(2, "buy", 1, 99)
        assert (await c.recv_type("reject"))["reason"] == "session_closed"
        await c.close()

    async def test_pipelined_orders_from_many_clients(self) -> None:
        """Ten clients pipeline 50 orders each; every one is acked, in order per client."""
        ex = Exchange(ExchangeConfig(position_limit=1_000, reference_price=100))
        server = ExchangeServer(ex, ServerConfig(port=0))
        await server.start()
        server.open_session()
        clients = [await client(server, f"bot{i}") for i in range(10)]

        async def run(i: int, c: RawClient) -> list[int]:
            for k in range(50):
                side = "buy" if i % 2 else "sell"
                price = 90 + (k % 5) if side == "buy" else 110 + (k % 5)
                await c.order(k, side, 1, price)
            acks: list[int] = []
            while len(acks) < 50:
                msg = await c.recv()
                assert msg is not None
                if msg["type"] == "ack":
                    acks.append(msg["client_order_id"])
                elif msg["type"] == "reject":
                    pytest.fail(f"unexpected reject {msg}")
            return acks

        # Respect max_open_orders (50 by default) per bot: each sends exactly 50 resting orders.
        results = await asyncio.gather(*(run(i, c) for i, c in enumerate(clients)))
        assert all(r == list(range(50)) for r in results)
        assert server.messages_in == 500
        for c in clients:
            await c.close()
        await server.stop()


class TestSlowConsumer:
    async def test_client_that_never_reads_is_dropped_and_its_orders_cancelled(self) -> None:
        ex = Exchange(
            ExchangeConfig(position_limit=10**6, max_open_orders=10**6, reference_price=100)
        )
        srv = ExchangeServer(ex, ServerConfig(port=0, outbound_queue_size=8))
        await srv.start()
        srv.open_session()
        try:
            slow = await RawClient.connect_stalled(srv, "slow")
            await slow.order(1, "sell", 5, 150)
            await wait_until(lambda: ex.engine.open_quantity("slow", Side.SELL) == 5)
            a, b = await client(srv, "a"), await client(srv, "b")

            async def drain(c: RawClient) -> None:
                with contextlib.suppress(Exception):
                    while await c.recv() is not None:
                        pass

            readers = [asyncio.create_task(drain(c)) for c in (a, b)]
            # a and b trade with each other: every trade is broadcast to "slow", and trades
            # (unlike book updates) are never conflated, so its buffer must overflow.
            for k in range(20_000):
                await a.order(k, "sell", 1, 100)
                await b.order(k, "buy", 1, 100)
                if "slow" not in srv.connected_bots:
                    break
            assert "slow" not in srv.connected_bots
            # Its resting order was cancelled at the moment it was dropped.
            assert ex.engine.open_quantity("slow", Side.SELL) == 0
            assert {"a", "b"} <= set(srv.connected_bots)
            for t in readers:
                t.cancel()
            check = await client(srv, "check")
            await check.order(1, "buy", 1, 50)
            assert (await check.recv_type("ack"))["client_order_id"] == 1
            await check.close()
            for c in (a, b):
                await c.close()
            slow.writer.transport.abort()
        finally:
            await srv.stop(grace=0.2)

    async def test_book_flood_is_conflated_not_fatal(self) -> None:
        """Regression (third review): a place/cancel flood got slower bots dropped."""
        ex = Exchange(ExchangeConfig(reference_price=100, max_open_orders=10**6))
        srv = ExchangeServer(ex, ServerConfig(port=0, outbound_queue_size=8))
        await srv.start()
        srv.open_session()
        try:
            victim = await RawClient.connect_stalled(srv, "victim")
            victim_conn = srv._by_name["victim"]
            flooder = await client(srv, "flooder")

            async def drain() -> None:
                with contextlib.suppress(Exception):
                    while await flooder.recv() is not None:
                        pass

            reader = asyncio.create_task(drain())
            # Flood until the victim's transport is past its high-water mark (its writer is
            # now blocked, so frames pile up in its 8-slot buffer), then flood a lot more.
            # Without conflation this drops the victim within a few dozen pairs.
            k = 0
            while victim_conn.writer.transport.get_write_buffer_size() <= 64 * 1024:
                await flooder.order(k, "buy", 1, 100)
                await flooder.send({"type": "cancel", "client_order_id": k})
                k += 1
                assert "victim" in srv.connected_bots, "victim dropped: book updates not conflated"
                assert k < 200_000, "victim's buffer never filled"
            for _ in range(2_000):
                await flooder.order(k, "buy", 1, 100)
                await flooder.send({"type": "cancel", "client_order_id": k})
                k += 1
            await asyncio.sleep(0.2)
            assert "victim" in srv.connected_bots
            assert len(victim_conn.frames) <= 1  # everything waiting collapsed into one update
            reader.cancel()
            await flooder.close()
            victim.writer.transport.abort()
        finally:
            await srv.stop(grace=0.2)

    def test_conflation_rules(self) -> None:
        conn = ClientConnection(writer=None, limit=3)  # type: ignore[arg-type]
        assert conn.send(b"b1", book=True)
        assert conn.send(b"b2", book=True)  # replaces b1
        assert conn.send(b"t1")
        assert conn.send(b"b3", book=True)
        assert conn.send(b"b4", book=True)  # replaces b3
        assert list(conn.frames) == [b"b2", b"t1", b"b4"]
        assert not conn.send(b"t2")  # full: non-book frames are never dropped silently
        assert conn.send(b"b5", book=True)  # but a book update still conflates
        assert list(conn.frames) == [b"b2", b"t1", b"b5"]


async def test_stop_with_connected_clients() -> None:
    srv = ExchangeServer(Exchange(), ServerConfig(port=0))
    await srv.start()
    c = await RawClient.connect(srv.port)
    await c.hello("alice")
    await asyncio.wait_for(srv.stop(grace=0.2), 3)
    assert await c.closed()


async def test_port_before_start_raises() -> None:
    with pytest.raises(RuntimeError):
        _ = ExchangeServer(Exchange()).port


# ------------------------------------------------------------------------------------------
# Regressions from the milestone 2 review
# ------------------------------------------------------------------------------------------


class TestHostileInput:
    async def test_deeply_nested_json_rejected_connection_kept(
        self, server: ExchangeServer
    ) -> None:
        c = await client(server, "alice")
        body = b"[" * 30_000 + b"]" * 30_000
        c.writer.write(struct.pack(">I", len(body)) + body)
        rej = await c.recv_type("reject")
        assert rej["reason"] == "invalid_message"
        await c.order(1, "buy", 1, 99)
        assert (await c.recv_type("ack"))["client_order_id"] == 1
        await c.close()

    async def test_deeply_nested_hello_gets_error(self, server: ExchangeServer) -> None:
        c = await RawClient.connect(server.port)
        body = b"[" * 30_000 + b"]" * 30_000
        c.writer.write(struct.pack(">I", len(body)) + body)
        err = await c.recv()
        assert err is not None
        assert err["reason"] == "invalid_message"
        assert await c.closed()

    async def test_large_non_ascii_echo_still_gets_reject(self, server: ExchangeServer) -> None:
        c = await client(server, "alice")
        await c.send({"type": "é" * 20_000})
        rej = await c.recv_type("reject")
        assert rej["reason"] == "invalid_message"
        assert len(rej["detail"]) < 200
        await c.send({"type": "cancel_all", "é" * 20_000: 1})
        assert (await c.recv_type("reject"))["reason"] == "invalid_message"
        await c.close()

    async def test_post_auth_framing_error_reports_closes_and_cancels(
        self, server: ExchangeServer
    ) -> None:
        a = await client(server, "alice")
        await a.order(1, "buy", 2, 99)
        await a.recv_type("ack")
        a.writer.write(struct.pack(">I", 0))
        err = await a.recv_type("error")
        assert err["reason"] == "invalid_message"
        assert await a.closed()
        await wait_until(lambda: len(server.exchange.engine) == 0)

    @pytest.mark.parametrize(
        "bad",
        [
            encode_frame({"type": "cancel", "client_order_id": -1}),  # schema error
            struct.pack(">I", 2) + b"[]",  # not a JSON object (PayloadError path)
        ],
        ids=["schema", "payload"],
    )
    async def test_invalid_flood_does_not_starve_other_clients(self, bad: bytes) -> None:
        ex = Exchange(ExchangeConfig(reference_price=100))
        srv = ExchangeServer(ex, ServerConfig(port=0, outbound_queue_size=100_000))
        await srv.start()
        srv.open_session()
        try:
            flooder = await client(srv, "flooder")
            victim = await client(srv, "victim")
            n = 20_000
            flooder.writer.write(bad * n)
            await flooder.writer.drain()
            await asyncio.sleep(0.01)  # flood is now buffered server-side
            await victim.order(1, "buy", 1, 99)
            await victim.recv_type("ack")
            # Round-robin: the victim's order was served long before the flood finished.
            assert srv.messages_in < n
        finally:
            await srv.stop(grace=0.1)


class TestConnections:
    async def test_wire_cancel_and_cancel_all(self, server: ExchangeServer) -> None:
        c = await client(server, "alice")
        for coid in (1, 2, 3):
            await c.order(coid, "buy", 1, 90 + coid)
            await c.recv_type("ack")
        await c.send({"type": "cancel", "client_order_id": 2})
        cancelled = await c.recv_type("cancelled")
        assert (cancelled["client_order_id"], cancelled["reason"]) == (2, "user")
        await c.send({"type": "cancel_all"})
        ids = {(await c.recv_type("cancelled"))["client_order_id"] for _ in range(2)}
        assert ids == {1, 3}
        await c.send({"type": "cancel", "client_order_id": 2})
        assert (await c.recv_type("reject"))["reason"] == "unknown_order"
        await c.close()

    async def test_token_over_the_wire(self) -> None:
        srv = ExchangeServer(Exchange(ExchangeConfig(token="pw")), ServerConfig(port=0))
        await srv.start()
        try:
            bad = await RawClient.connect(srv.port)
            await bad.send({"type": "hello", "name": "a", "token": "nope"})
            err = await bad.recv()
            assert err is not None
            assert err["reason"] == "bad_token"
            assert await bad.closed()
            good = await RawClient.connect(srv.port)
            await good.send({"type": "hello", "name": "a", "token": "pw"})
            welcome = await good.recv()
            assert welcome is not None
            assert welcome["type"] == "welcome"
            await good.close()
        finally:
            await srv.stop()

    async def test_name_freed_when_old_connection_closes(self, server: ExchangeServer) -> None:
        old = await client(server, "alice")
        dup = await RawClient.connect(server.port)
        await dup.send({"type": "hello", "name": "alice"})
        err = await dup.recv()
        assert err is not None
        assert err["reason"] == "name_in_use"
        await old.close()
        await wait_until(lambda: "alice" not in server.connected_bots)
        again = await client(server, "alice")
        await again.close()

    async def test_max_connections(self) -> None:
        srv = ExchangeServer(Exchange(), ServerConfig(port=0, max_connections=2))
        await srv.start()
        try:
            a = await client(srv, "a")
            b = await client(srv, "b")
            c = await RawClient.connect(srv.port)
            err = await c.recv()
            assert err is not None
            assert err["detail"] == "too many connections"
            assert await c.closed()
            await a.close()
            await b.close()
        finally:
            await srv.stop()


class TestShutdown:
    async def test_stop_with_half_closed_non_reading_client(self) -> None:
        """Regression: stop() used to hang forever on a peer that stopped reading."""
        ex = Exchange(
            ExchangeConfig(position_limit=10**6, max_open_orders=10**6, reference_price=100)
        )
        srv = ExchangeServer(ex, ServerConfig(port=0, close_timeout=0.2))
        await srv.start()
        srv.open_session()
        stuck = await RawClient.connect_stalled(srv, "stuck")
        fast = await client(srv, "fast")

        async def drain_fast() -> None:
            with contextlib.suppress(Exception):
                while await fast.recv() is not None:
                    pass

        reader_task = asyncio.create_task(drain_fast())
        # Send market data until the server's transport buffer for "stuck" is past its
        # high-water mark (so its writer is blocked in drain()), then half-close it.
        stuck_conn = srv._by_name["stuck"]
        for k in range(100_000):
            await fast.order(k, "buy", 1, 100)
            await fast.send({"type": "cancel", "client_order_id": k})
            if stuck_conn.writer.transport.get_write_buffer_size() > 64 * 1024:
                break
        assert stuck_conn.writer.transport.get_write_buffer_size() > 64 * 1024
        assert "stuck" in srv.connected_bots
        stuck.writer.write_eof()
        await asyncio.sleep(0.1)
        await asyncio.wait_for(srv.stop(grace=0.2), 5)
        assert srv.connection_count == 0
        reader_task.cancel()
        stuck.writer.transport.abort()
        fast.writer.transport.abort()

    async def test_stop_with_unauthenticated_client(self) -> None:
        srv = ExchangeServer(Exchange(), ServerConfig(port=0, hello_timeout=30))
        await srv.start()
        c = await RawClient.connect(srv.port)
        await asyncio.sleep(0.05)
        await asyncio.wait_for(srv.stop(grace=0.2), 3)
        assert await c.closed()
        assert srv.connection_count == 0


class TestSecondReviewRegressions:
    async def test_slow_drop_cancels_orders_synchronously(self, server: ExchangeServer) -> None:
        """Orders must be gone the moment the drop happens, not when the reader wakes."""
        slow = await client(server, "slow")
        await slow.order(1, "sell", 5, 105)
        await slow.recv_type("ack")
        conn = server._by_name["slow"]
        while len(conn.frames) < conn.limit:
            conn.send(b"x")
        # Any non-book broadcast now overflows "slow"'s buffer.
        # No await between here and the asserts.
        server.dispatch([(None, SessionState(open=True))])
        assert "slow" not in server.connected_bots
        assert server.exchange.engine.open_quantity("slow", Side.SELL) == 0
        slow.writer.transport.abort()

    async def test_frames_buffered_from_dropped_client_are_ignored(
        self, server: ExchangeServer, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Regression: buffered frames were processed after a drop, raising in handle()."""
        slow = await client(server, "slow")
        await slow.order(1, "buy", 1, 95)
        await slow.recv_type("ack")
        conn = server._by_name["slow"]
        # Pipeline many frames, give the server a moment to buffer them, then drop the client
        # synchronously while its reader still has frames to process.
        slow.writer.write(encode_frame({"type": "cancel_all"}) * 2_000)
        await slow.writer.drain()
        await asyncio.sleep(0.02)
        while len(conn.frames) < conn.limit:
            conn.send(b"x")
        before = server.messages_in
        with caplog.at_level(logging.ERROR):
            server.dispatch([(None, SessionState(open=True))])
            await wait_until(lambda: server.connection_count == 0)
        assert server.messages_in == before
        assert not [r for r in caplog.records if r.levelno >= logging.ERROR]

    async def test_surrogates_over_the_wire(self, server: ExchangeServer) -> None:
        c = await client(server, "alice")
        c.writer.write(_raw(b'{"type":"cancel_all","\\ud800":1}'))
        assert (await c.recv_type("reject"))["reason"] == "invalid_message"
        await c.order(1, "buy", 1, 99)
        assert (await c.recv_type("ack"))["client_order_id"] == 1
        await c.close()
        h = await RawClient.connect(server.port)
        h.writer.write(_raw(b'{"type":"hello","name":"bob","\\udfff":1}'))
        err = await h.recv()
        assert err is not None
        assert err["reason"] == "invalid_message"
        assert await h.closed()

    async def test_surrogate_token_gets_bad_token(self) -> None:
        srv = ExchangeServer(Exchange(ExchangeConfig(token="pw")), ServerConfig(port=0))
        await srv.start()
        try:
            c = await RawClient.connect(srv.port)
            c.writer.write(_raw(b'{"type":"hello","name":"a","token":"\\ud800"}'))
            err = await c.recv()
            assert err is not None
            assert err["reason"] == "bad_token"
            assert await c.closed()
        finally:
            await srv.stop()

    async def test_welcome_reports_position_after_reconnect(self, server: ExchangeServer) -> None:
        a = await client(server, "alice")
        b = await client(server, "bob")
        await a.order(1, "sell", 3, 100)
        await a.recv_type("ack")
        await b.order(1, "buy", 3)
        await b.recv_type("fill")
        await b.close()
        await wait_until(lambda: "bob" not in server.connected_bots)
        again = await RawClient.connect(server.port)
        welcome = await again.hello("bob")
        assert (welcome["position"], welcome["cash"]) == (3, -300)
        await again.close()
        await a.close()


def _raw(body: bytes) -> bytes:
    return struct.pack(">I", len(body)) + body


class TestThirdReviewRegressions:
    async def test_oversize_header_gets_error_and_close(self, server: ExchangeServer) -> None:
        c = await client(server, "alice")
        c.writer.write(struct.pack(">I", 65_537))
        err = await c.recv_type("error")
        assert err["reason"] == "invalid_message"
        assert await c.closed()

    async def test_cancel_all_with_nothing_open_sends_nothing(self, server: ExchangeServer) -> None:
        c = await client(server, "alice")
        await c.send({"type": "cancel_all"})
        await c.order(1, "buy", 1, 99)
        # The very next message is the ack for the order: cancel_all produced no reply.
        assert (await c.recv())["type"] == "ack"  # type: ignore[index]
        await c.close()

    async def test_roster_over_the_wire(self) -> None:
        ex = Exchange(ExchangeConfig(bot_tokens={"a": "ta", "b": "tb"}))
        srv = ExchangeServer(ex, ServerConfig(port=0))
        await srv.start()
        try:
            for name, token, ok in (("a", "tb", False), ("z", "ta", False), ("a", "ta", True)):
                c = await RawClient.connect(srv.port)
                await c.send({"type": "hello", "name": name, "token": token})
                reply = await c.recv()
                assert reply is not None
                assert (reply["type"] == "welcome") is ok, reply
                if not ok:
                    assert reply["reason"] == "bad_token"
                await c.close()
        finally:
            await srv.stop()

    async def test_idle_sockets_cannot_lock_out_real_bots(self) -> None:
        """Regression (fourth review): 16 idle sockets refused every newcomer, roster or not."""
        srv = ExchangeServer(
            Exchange(), ServerConfig(port=0, hello_timeout=30, max_pending_handshakes=3)
        )
        await srv.start()
        try:
            idle = [await RawClient.connect(srv.port) for _ in range(3)]
            await wait_until(lambda: srv.connection_count == 3)
            real = await client(srv, "real")  # evicts the oldest idle socket, then logs in
            assert "real" in srv.connected_bots
            err = await idle[0].recv()
            assert err is not None
            assert err["detail"] == "evicted: too many pending handshakes"
            assert await idle[0].closed()
            # Repeated idle sockets just keep evicting each other; real bots still get in,
            # and an authenticated bot is never evicted (it left the pending pool).
            more = [await RawClient.connect(srv.port) for _ in range(5)]
            again = await client(srv, "real2")
            await asyncio.sleep(0.05)
            assert {"real", "real2"} <= set(srv.connected_bots)
            for c in [*idle, *more]:
                c.writer.transport.abort()
            await real.close()
            await again.close()
        finally:
            await srv.stop(grace=0.2)


class TestFifthReviewRegressions:
    def test_old_connection_cleanup_spares_new_session(self) -> None:
        """The identity guard in _end_session, tested directly (the race is hard to stage)."""
        ex = Exchange(ExchangeConfig(reference_price=100))
        srv = ExchangeServer(ex)
        old = ClientConnection(writer=None, limit=10, name="alice")  # type: ignore[arg-type]
        new = ClientConnection(writer=None, limit=10, name="alice")  # type: ignore[arg-type]
        ex.connect("alice")
        ex.open_session()
        srv._by_name["alice"] = new
        ex.handle("alice", NewOrder(1, Side.BUY, OrderType.LIMIT, 2, 99))
        srv._end_session(old)  # the stale handler finishing late
        assert srv._by_name["alice"] is new
        assert ex.accounts["alice"].connected
        assert ex.engine.open_quantity("alice", Side.BUY) == 2
        srv._end_session(new)
        assert not ex.accounts["alice"].connected
        assert ex.engine.open_quantity("alice", Side.BUY) == 0

    async def test_evicted_connection_cannot_log_in_with_hello_in_flight(self) -> None:
        srv = ExchangeServer(Exchange())
        reader = asyncio.StreamReader()
        reader.feed_data(encode_frame({"type": "hello", "name": "late"}))
        conn = ClientConnection(writer=None, limit=10, closing=True)  # type: ignore[arg-type]
        assert not await srv._authenticate(conn, reader)
        assert "late" not in srv.connected_bots
        assert "late" not in srv.exchange.accounts

    async def test_dropped_slow_consumer_socket_is_actually_closed(self) -> None:
        """A dropped consumer whose socket is backed up must be aborted, not closed politely:
        a graceful close would wait forever on a peer that never reads."""
        ex = Exchange(
            ExchangeConfig(reference_price=100, max_open_orders=10**6, position_limit=10**6)
        )
        # A long close_timeout, so the graceful-close fallback can't do the abort's job.
        srv = ExchangeServer(ex, ServerConfig(port=0, close_timeout=30))
        await srv.start()
        srv.open_session()
        try:
            slow = await RawClient.connect_stalled(srv, "slow")
            conn = srv._by_name["slow"]
            a, b = await client(srv, "a"), await client(srv, "b")

            async def drain(c: RawClient) -> None:
                with contextlib.suppress(Exception):
                    while await c.recv() is not None:
                        pass

            readers = [asyncio.create_task(drain(c)) for c in (a, b)]
            k = 0
            while conn.writer.transport.get_write_buffer_size() <= 64 * 1024:
                await a.order(k, "sell", 1, 100)  # trades: never conflated
                await b.order(k, "buy", 1, 100)
                k += 1
                assert k < 100_000
            while len(conn.frames) < conn.limit:
                conn.send(b"x")
            srv.dispatch([(None, SessionState(open=True))])  # drop "slow"
            # "slow" never reads or closes; the server must still release the connection.
            await wait_until(lambda: srv.connection_count == 2, timeout=3)
            for t in readers:
                t.cancel()
            for c in (a, b):
                await c.close()
            slow.writer.transport.abort()
        finally:
            await srv.stop(grace=0.2)


def test_closing_connection_leaves_pending_pool() -> None:
    srv = ExchangeServer(Exchange())
    conn = ClientConnection(writer=None, limit=10)  # type: ignore[arg-type]
    srv._pending[conn] = None
    srv._close(conn)
    assert conn not in srv._pending
