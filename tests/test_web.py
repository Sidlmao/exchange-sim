"""Tests for the live leaderboard app."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import threading

import httpx
import pytest

from exsim.cli import _url_host
from exsim.engine import OrderType, Side
from exsim.protocol.messages import NewOrder
from exsim.server.exchange import Exchange, ExchangeConfig
from exsim.server.server import ExchangeServer, ServerConfig
from exsim.web import app as web_app
from exsim.web.app import WebServer, create_app, serve_in_background, snapshot


def busy_exchange() -> Exchange:
    ex = Exchange(ExchangeConfig(reference_price=100, position_limit=10))
    for name in ("alice", "bob"):
        ex.connect(name)
    ex.open_session()
    ex.handle("alice", NewOrder(1, Side.SELL, OrderType.LIMIT, 5, 101))
    ex.handle("alice", NewOrder(2, Side.SELL, OrderType.LIMIT, 2, 103))
    ex.handle("bob", NewOrder(1, Side.BUY, OrderType.LIMIT, 3, 101))  # trade 3 @ 101
    ex.handle("bob", NewOrder(2, Side.BUY, OrderType.LIMIT, 4, 99))
    return ex


class TestSnapshot:
    def test_contents(self) -> None:
        s = snapshot(busy_exchange())
        assert s["session_open"] is True
        assert s["last_trade"] == 101
        assert s["trade_count"] == 1
        assert (s["best_bid"], s["best_ask"]) == (99, 101)
        assert s["mark"] == 101  # last trade
        assert s["book"] == {"bids": ((99, 4),), "asks": ((101, 2), (103, 2))}
        assert [r["name"] for r in s["standings"]] == ["alice", "bob"]  # tie at 0: by name
        bob = s["standings"][1]
        assert (bob["position"], bob["cash"], bob["pnl"]) == (3, -303, 0)
        assert s["trades"] == [
            {
                "seq": s["trades"][0]["seq"],
                "price": 101,
                "quantity": 3,
                "buyer": "bob",
                "seller": "alice",
                "aggressor": "buy",
            }
        ]
        assert sum(r["pnl"] for r in s["standings"]) == 0

    def test_connected_flag_matches_the_exchange_accounts(self) -> None:
        """Same source as the CLI leaderboard and results.json, so they can't disagree."""
        ex = busy_exchange()
        ex.disconnect("bob")
        rows = {r["name"]: r["connected"] for r in snapshot(ex, ExchangeServer(ex))["standings"]}
        assert rows == {"alice": True, "bob": False}

    def test_empty_exchange(self) -> None:
        s = snapshot(Exchange())
        assert s["standings"] == []
        assert s["trades"] == []
        assert s["book"] == {"bids": (), "asks": ()}
        assert s["mark"] == 10_000


def asgi_client(exchange: Exchange) -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=create_app(exchange))
    return httpx.AsyncClient(transport=transport, base_url="http://test")


class TestApp:
    async def test_index_and_state(self) -> None:
        async with asgi_client(busy_exchange()) as client:
            page = await client.get("/")
            assert page.status_code == 200
            assert "text/html" in page.headers["content-type"]
            assert "api/state" in page.text
            state = (await client.get("/api/state")).json()
        assert state["book"]["asks"] == [[101, 2], [103, 2]]
        assert state["standings"][0]["name"] == "alice"

    async def test_page_never_uses_inner_html(self) -> None:
        """Bot names reach the page; it must only ever set them as text."""
        async with asgi_client(Exchange()) as client:
            html = (await client.get("/")).text
        assert "innerHTML" not in html
        assert "insertAdjacentHTML" not in html


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


async def test_serve_in_background_shares_the_loop() -> None:
    ex = Exchange(ExchangeConfig(reference_price=100))
    server = ExchangeServer(ex, ServerConfig(port=0))
    await server.start()
    port = free_port()
    web = await serve_in_background(server, "127.0.0.1", port)
    try:
        async with httpx.AsyncClient() as http:
            first = (await http.get(f"http://127.0.0.1:{port}/api/state")).json()
            assert first["session_open"] is False
            server.open_session()
            ex.connect("carol")
            second = (await http.get(f"http://127.0.0.1:{port}/api/state")).json()
            assert second["session_open"] is True
            assert [r["name"] for r in second["standings"]] == ["carol"]
    finally:
        await web.stop()
        await server.stop()


# ------------------------------------------------------------------------------------------
# Regressions from the first milestone 5 review
# ------------------------------------------------------------------------------------------


async def test_snapshot_runs_on_the_event_loop_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression: plain-def handlers ran in FastAPI's thread pool, racing the exchange."""
    threads: list[str] = []
    real = web_app.snapshot

    def spy(exchange: Exchange, server: ExchangeServer | None = None) -> dict[str, object]:
        threads.append(threading.current_thread().name)
        return real(exchange, server)

    monkeypatch.setattr(web_app, "snapshot", spy)
    async with asgi_client(busy_exchange()) as client:
        await client.get("/api/state")
    assert threads == [threading.main_thread().name]


async def test_snapshots_stay_consistent_while_trading() -> None:
    ex = Exchange(ExchangeConfig(reference_price=100, position_limit=10**6))
    server = ExchangeServer(ex, ServerConfig(port=0))
    await server.start()
    port = free_port()
    web = await serve_in_background(server, "127.0.0.1", port)
    ex.connect("a")
    ex.connect("b")
    ex.open_session()
    stop = asyncio.Event()

    async def churn() -> None:
        k = 0
        while not stop.is_set():
            ex.handle("a", NewOrder(k, Side.SELL, OrderType.LIMIT, 1, 100))
            ex.handle("b", NewOrder(k, Side.BUY, OrderType.MARKET, 1))
            k += 1
            await asyncio.sleep(0)

    task = asyncio.create_task(churn())
    try:
        async with httpx.AsyncClient() as http:
            for _ in range(200):
                s = (await http.get(f"http://127.0.0.1:{port}/api/state")).json()
                assert sum(r["position"] for r in s["standings"]) == 0
                assert sum(r["pnl"] for r in s["standings"]) == 0
    finally:
        stop.set()
        await task
        await web.stop()
        await server.stop()


async def test_port_in_use_raises_instead_of_exiting() -> None:
    """Regression: uvicorn called sys.exit() on a failed bind, killing the exchange."""
    server = ExchangeServer(Exchange(), ServerConfig(port=0))
    await server.start()
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        with pytest.raises(OSError, match="in use"):
            await serve_in_background(server, "127.0.0.1", busy.getsockname()[1])
    await server.stop()  # the loop and process are still fine


async def test_stop_never_raises() -> None:
    server = ExchangeServer(Exchange(), ServerConfig(port=0))
    await server.start()
    web = await serve_in_background(server, "127.0.0.1", free_port())
    await web.stop()
    await web.stop()  # stopping twice is harmless
    await server.stop()


async def test_page_has_no_html_injection_sinks_and_trades_serialise() -> None:
    async with asgi_client(busy_exchange()) as client:
        html = (await client.get("/")).text
        state = (await client.get("/api/state")).json()
    for sink in (
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "DOMParser",
        "createContextualFragment",
        "eval(",
    ):
        assert sink not in html, sink
    assert state["trades"][0]["aggressor"] == "buy"


# ------------------------------------------------------------------------------------------
# Regressions from the second milestone 5 review
# ------------------------------------------------------------------------------------------


async def test_keyed_app_hides_everything_without_the_key() -> None:
    """The page shows more than bots get over the protocol, so it must not be findable."""
    app = create_app(busy_exchange(), key="s3cret")
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        for path in ("/", "/api/state", "/docs", "/openapi.json", "/s3cre/api/state"):
            assert (await client.get(path)).status_code == 404, path
        assert (await client.get("/s3cret/")).status_code == 200
        assert (await client.get("/s3cret/api/state")).json()["trade_count"] == 1


async def test_page_fetches_state_relative_to_its_own_url() -> None:
    async with asgi_client(Exchange()) as client:
        html = (await client.get("/")).text
    assert 'fetch("api/state"' in html  # works under /<key>/ as well as /


def test_recent_trades_are_newest_first_and_capped() -> None:
    ex = Exchange(ExchangeConfig(reference_price=100, position_limit=10**6))
    ex.connect("a")
    ex.connect("b")
    ex.open_session()
    for k in range(25):
        ex.handle("a", NewOrder(k, Side.SELL, OrderType.LIMIT, 1, 100 + k))
        ex.handle("b", NewOrder(k, Side.BUY, OrderType.MARKET, 1))
    trades = snapshot(ex)["trades"]
    assert len(trades) == 20
    assert [t["price"] for t in trades[:3]] == [124, 123, 122]


async def test_ipv6_host() -> None:
    if not socket.has_ipv6:
        pytest.skip("no IPv6")
    server = ExchangeServer(Exchange(), ServerConfig(port=0))
    await server.start()
    try:
        web = await serve_in_background(server, "::1", 0)
    except OSError:
        await server.stop()
        pytest.skip("IPv6 loopback unavailable")
    await web.stop()
    await server.stop()


# ------------------------------------------------------------------------------------------
# Regressions from the third milestone 5 review
# ------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("host", "shown"),
    [
        ("127.0.0.1", "127.0.0.1"),
        ("0.0.0.0", "127.0.0.1"),
        ("::", "127.0.0.1"),
        ("", "127.0.0.1"),
        ("::1", "[::1]"),
        ("localhost", "localhost"),
    ],
)
def test_url_host(host: str, shown: str) -> None:
    assert _url_host(host) == shown


async def test_wildcard_ipv6_host_is_reachable_on_127_0_0_1() -> None:
    """Regression: `--host ::` bound IPv6-only, so the printed 127.0.0.1 URL failed."""
    if not socket.has_dualstack_ipv6():
        pytest.skip("no dual-stack support")
    server = ExchangeServer(Exchange(), ServerConfig(port=0))
    await server.start()
    port = free_port()
    web = await serve_in_background(server, "::", port, key="k")
    try:
        async with httpx.AsyncClient() as http:
            r = await http.get(f"http://127.0.0.1:{port}/k/api/state")
            assert r.status_code == 200
    finally:
        await web.stop()
        await server.stop()


class _FakeUvicorn:
    should_exit = False


async def test_stop_times_out_on_a_hung_server_without_raising() -> None:
    task = asyncio.create_task(asyncio.sleep(3600))
    web = WebServer(_FakeUvicorn(), task)  # type: ignore[arg-type]
    await web.stop(timeout=0.05)
    assert task.cancelled()


async def test_stop_passes_on_caller_cancellation_and_cleans_up() -> None:
    inner = asyncio.create_task(asyncio.sleep(3600))
    web = WebServer(_FakeUvicorn(), inner)  # type: ignore[arg-type]
    caller = asyncio.create_task(web.stop(timeout=60))
    await asyncio.sleep(0.01)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    await asyncio.sleep(0)
    assert inner.cancelled()


async def test_stop_swallows_a_crashed_server_task() -> None:
    async def crash() -> None:
        raise RuntimeError("boom")

    task = asyncio.create_task(crash())
    await asyncio.sleep(0)
    web = WebServer(_FakeUvicorn(), task)  # type: ignore[arg-type]
    await web.stop(timeout=1)  # logged, not raised


async def test_startup_interrupted_does_not_orphan_the_server() -> None:
    server = ExchangeServer(Exchange(), ServerConfig(port=0))
    await server.start()
    port = free_port()
    before = set(asyncio.all_tasks())
    starting = asyncio.create_task(serve_in_background(server, "127.0.0.1", port))
    # Let startup get going (socket bound, uvicorn task created) before interrupting it.
    for _ in range(50):
        await asyncio.sleep(0)
        if len(asyncio.all_tasks() - before) > 1:
            break
    assert len(asyncio.all_tasks() - before) > 1, "startup never began"
    starting.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await starting
    await asyncio.sleep(0.05)
    leftovers = [t for t in asyncio.all_tasks() - before if not t.done()]
    assert leftovers == []
    with socket.socket() as probe:  # the port was released
        probe.bind(("127.0.0.1", port))
    await server.stop()
