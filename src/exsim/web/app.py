"""Live leaderboard: a FastAPI app serving one HTML page and a JSON state endpoint.

The app runs on the *same* event loop as the exchange server, and its handlers are
``async def`` with no ``await`` inside, so each snapshot runs to completion on the loop
thread between two exchange events: it can never observe the exchange halfway through
processing an order. (A plain ``def`` handler would be run by FastAPI on a worker thread,
racing the loop: that was the first version's bug.) No locks, no copies across threads.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import socket
from collections.abc import Generator
from dataclasses import asdict
from pathlib import Path
from typing import Any, override

import uvicorn
from fastapi import FastAPI
from fastapi.responses import FileResponse

from exsim.server.exchange import Exchange
from exsim.server.server import ExchangeServer

log = logging.getLogger(__name__)

STATIC = Path(__file__).parent / "static"
DEPTH_LEVELS = 10


def snapshot(exchange: Exchange, server: ExchangeServer | None = None) -> dict[str, Any]:
    """Everything the page shows, as JSON-ready data. Prices are integer ticks (cents)."""
    depth = exchange.engine.depth(DEPTH_LEVELS)
    top = exchange.engine.top_of_book()
    connected = set(server.connected_bots) if server is not None else None
    standings = []
    for s in exchange.standings():
        row = asdict(s)
        if connected is not None:
            row["connected"] = s.name in connected
        standings.append(row)
    return {
        "session_open": exchange.session_open,
        "seq": exchange.seq,
        "mark": exchange.mark_price(),
        "last_trade": exchange.last_trade_price,
        "trade_count": exchange.trade_count,
        "position_limit": exchange.config.position_limit,
        "best_bid": top.bid_price,
        "best_ask": top.ask_price,
        "book": {"bids": depth.bids, "asks": depth.asks},
        "standings": standings,
        "trades": [asdict(t) for t in list(exchange.recent_trades)[:20]],
    }


def create_app(
    exchange: Exchange, server: ExchangeServer | None = None, key: str | None = None
) -> FastAPI:
    """Build the leaderboard app for ``exchange``.

    With ``key``, the page and API live under ``/<key>/`` and every other path is a 404.
    The page shows far more than bots get over the protocol (depth, trade counterparties,
    every competitor's position and P&L), and bots run on the same machine, so the CLI
    serves it under a random key that only the person running the competition sees.
    """
    app = FastAPI(title="exsim leaderboard", docs_url=None, redoc_url=None, openapi_url=None)
    prefix = f"/{key}" if key else ""

    # ``async def`` matters: FastAPI runs plain ``def`` endpoints in a thread pool.
    @app.api_route(prefix + "/", methods=["GET", "HEAD"])
    async def index() -> FileResponse:
        return FileResponse(STATIC / "index.html")

    @app.get(prefix + "/api/state")
    async def state() -> dict[str, Any]:
        return snapshot(exchange, server)

    return app


class _NoSignalServer(uvicorn.Server):
    """uvicorn server that leaves process signals alone.

    The exchange process owns SIGINT/SIGTERM (Ctrl-C ends the competition and prints the
    final leaderboard); by default uvicorn's ``serve()`` would capture them for itself.
    """

    @override
    @contextlib.contextmanager
    def capture_signals(self) -> Generator[None]:
        yield


class WebServer:
    """A uvicorn server running as a task on the current event loop."""

    def __init__(self, server: uvicorn.Server, task: asyncio.Task[None]) -> None:
        self._server = server
        self._task = task

    async def stop(self, timeout: float = 5.0) -> None:
        """Shut the web server down.

        Doesn't raise for the web server's own problems (it runs on the exchange's shutdown
        path), but a cancellation of the *caller* is passed on after cleaning up.
        """
        self._server.should_exit = True
        try:
            await asyncio.wait_for(asyncio.shield(self._task), timeout)
        except TimeoutError:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
        except asyncio.CancelledError:
            self._task.cancel()
            raise
        except Exception:
            log.exception("web server task failed")


def bind_web_socket(host: str, port: int) -> socket.socket:
    """Bind and listen on ``host:port`` for the leaderboard. Raises ``OSError``.

    Binding ourselves (rather than letting uvicorn do it) matters twice over: uvicorn calls
    ``sys.exit()`` when it can't bind, which would end the exchange process; and the CLI
    binds *before* spawning any bot, so no bot can take the port first. IPv4 and IPv6 both
    work; a wildcard (``::`` / ``""``) binds dual-stack.
    """
    if host in ("", "::") and socket.has_dualstack_ipv6():
        return socket.create_server(("::", port), family=socket.AF_INET6, dualstack_ipv6=True)
    family = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)[0][0]
    return socket.create_server((host, port), family=family)


async def serve_in_background(
    server: ExchangeServer,
    host: str = "127.0.0.1",
    port: int = 0,
    key: str | None = None,
    *,
    sock: socket.socket | None = None,
) -> WebServer:
    """Serve the leaderboard for ``server`` and return once it is listening.

    Uses ``sock`` if given (already bound, see ``bind_web_socket``), else binds ``host:port``.
    """
    if sock is None:
        sock = bind_web_socket(host, port)
    config = uvicorn.Config(
        create_app(server.exchange, server, key),
        log_level="warning",
        lifespan="off",  # the app has no lifespan hooks; also avoids uvicorn's sys.exit path
        timeout_graceful_shutdown=2,
        # Caps concurrent connections (beyond it uvicorn answers 503), bounding how much
        # work the page can put on the exchange's loop at once.
        limit_concurrency=32,
    )
    web = _NoSignalServer(config)
    task = asyncio.create_task(web.serve(sockets=[sock]))
    try:
        while not web.started:
            if task.done():
                exc = task.exception()
                raise RuntimeError(f"web server failed to start: {exc}") from exc
            await asyncio.sleep(0.01)
    except BaseException:
        task.cancel()  # interrupted or failed during startup: don't orphan the task/socket
        sock.close()
        raise
    return WebServer(web, task)
