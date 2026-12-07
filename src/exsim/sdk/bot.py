"""``Bot``: the base class strategies subclass.

A bot overrides any of the ``on_*`` callbacks and calls ``buy``/``sell``/``cancel`` from
them. Callbacks are plain (non-async) methods; orders they place are sent immediately and
flushed when the callback returns. The base class keeps an up-to-date view of the bot's
position, cash, open orders and the top of book, so strategies don't have to.

Minimal example::

    class Joiner(Bot):
        def on_book(self, book: BookUpdate) -> None:
            qty = min(5, self.room(Side.BUY))
            if self.session_open and not self.open_orders and self.best_bid and qty > 0:
                self.buy(qty, self.clamp_to_band(self.best_bid))

    asyncio.run(Joiner("joiner").run(port=7001))
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from exsim.engine.types import Side
from exsim.protocol.framing import FrameError, PayloadError
from exsim.protocol.messages import (
    Ack,
    BookUpdate,
    Cancelled,
    Error,
    FillReport,
    MessageError,
    Reject,
    RejectCode,
    ServerMessage,
    SessionState,
    Trade,
    Welcome,
)
from exsim.sdk.client import ConnectionRejectedError, ExchangeClient

log = logging.getLogger(__name__)

CONNECT_RETRIES = 5
"""Attempts to connect when the server answers ``server_full``."""


class OrderSender(Protocol):
    """What ``Bot`` needs to send orders. ``ExchangeClient`` implements it; so can a fake."""

    def new_order(
        self, client_order_id: int, side: Side, quantity: int, price: int | None = None
    ) -> None:
        """Send a new order."""

    def cancel(self, client_order_id: int) -> None:
        """Send a cancel."""

    def cancel_all(self) -> None:
        """Send a cancel-all."""


@dataclass(slots=True)
class OpenOrder:
    """The bot's view of one of its live orders."""

    client_order_id: int
    side: Side
    price: int | None
    quantity: int
    remaining: int
    acked: bool = False


class Bot:
    """Base class for trading bots.

    Attributes available inside callbacks:

    * ``position``, ``cash``: from ``welcome``, then from each fill (the exchange sends its
      authoritative post-trade values, so they cannot drift).
    * ``best_bid``, ``best_ask``, ``bid_size``, ``ask_size``: top of book (``None`` if empty).
    * ``last_trade``: last trade price seen, or ``None``.
    * ``open_orders``: live orders by client order id, including ones not yet acked and
      market orders in flight. ``cancel``/``cancel_all`` move orders out of it at once,
      into ``pending_cancels``, where they stay until the exchange confirms they are gone
      (``cancelled``, a final fill, or a reject of the cancel).
    * ``position_limit``, ``max_open_orders``, ``reference_price``, ``price_band``: venue
      settings from ``welcome``.
    * ``session_open``: whether the exchange is accepting orders.
    """

    #: Seconds between ``on_timer`` calls while the session is open.
    timer_interval: float = 0.25

    # Per-connection state, (re)initialised by ``_reset_connection_state``.
    open_orders: dict[int, OpenOrder]
    pending_cancels: dict[int, OpenOrder]
    best_bid: int | None
    best_ask: int | None
    bid_size: int
    ask_size: int
    last_trade: int | None

    def __init__(self, name: str) -> None:
        self.name = name
        self.position = 0
        self.cash = 0
        self.position_limit = 0
        self.max_open_orders = 0
        self.reference_price = 0
        self.price_band: int | None = None
        self.session_open = False
        self._client: OrderSender | None = None
        self._next_coid = 0
        self._reset_connection_state()

    # ----------------------------------------------------------------------------------
    # Callbacks for subclasses. All optional.
    # ----------------------------------------------------------------------------------

    def on_start(self) -> None:
        """Handle startup, once per connection, right after ``welcome``.

        The book snapshot arrives just after this, so ``best_bid``/``best_ask`` are still
        ``None`` here; react to the book in ``on_book``.
        """

    def on_book(self, book: BookUpdate) -> None:
        """Handle a change in the top of book."""

    def on_trade(self, trade: Trade) -> None:
        """Handle a trade on the exchange (anyone's)."""

    def on_ack(self, ack: Ack) -> None:
        """Handle acceptance of one of this bot's orders."""

    def on_fill(self, fill: FillReport) -> None:
        """Handle a fill of one of this bot's orders."""

    def on_cancelled(self, cancelled: Cancelled) -> None:
        """Handle the cancellation of one of this bot's orders."""

    def on_reject(self, reject: Reject) -> None:
        """Handle a rejected request."""

    def on_error(self, error: Error) -> None:
        """Handle a fatal exchange error (the connection is about to close)."""

    def on_timer(self) -> None:
        """Act on a timer: called every ``timer_interval`` seconds while trading is open."""

    def on_session(self, is_open: bool) -> None:
        """Handle trading opening or closing."""

    # ----------------------------------------------------------------------------------
    # Actions
    # ----------------------------------------------------------------------------------

    def buy(self, quantity: int, price: int | None = None) -> int:
        """Send a buy order (market if ``price`` is ``None``). Returns its client order id."""
        return self.place(Side.BUY, quantity, price)

    def sell(self, quantity: int, price: int | None = None) -> int:
        """Send a sell order (market if ``price`` is ``None``). Returns its client order id."""
        return self.place(Side.SELL, quantity, price)

    def place(self, side: Side, quantity: int, price: int | None = None) -> int:
        """Send an order on ``side`` (market if ``price`` is ``None``). Returns its id.

        Raises ``ValueError`` for a non-positive or non-integer quantity or price, which the
        exchange would reject anyway, so a bug fails loudly in the bot instead.
        """
        if type(quantity) is not int or quantity <= 0:
            raise ValueError(f"quantity must be a positive int, got {quantity!r}")
        if price is not None and (type(price) is not int or price <= 0):
            raise ValueError(f"price must be a positive int or None, got {price!r}")
        client = self._require_client()
        coid = self._next_coid
        self._next_coid += 1
        # Market orders are tracked too, until their fill/cancel arrives, so ``room()``
        # accounts for them while they are in flight.
        self.open_orders[coid] = OpenOrder(coid, side, price, quantity, quantity)
        client.new_order(coid, side, quantity, price)
        return coid

    def cancel(self, client_order_id: int) -> None:
        """Cancel one live order. It leaves ``open_orders`` at once (see ``cancel_all``)."""
        self._require_client().cancel(client_order_id)
        order = self.open_orders.pop(client_order_id, None)
        if order is not None:
            self.pending_cancels[client_order_id] = order

    def cancel_all(self) -> None:
        """Cancel every live order. ``open_orders`` is emptied at once.

        Cancelled orders move to ``pending_cancels`` and still count in ``room()`` until the
        exchange confirms each one. That matters when an order has already filled at the
        exchange but the fill hasn't arrived yet: the bot's ``position`` is stale, so if
        the order stopped counting immediately, ``room()`` would overstate what is safe.
        Counting it until it's confirmed keeps the "never rejected for position_limit"
        guarantee. Requoting straight after ``cancel_all()`` is therefore safe, just slightly
        conservative near the limit.
        """
        self._require_client().cancel_all()
        self.pending_cancels.update(self.open_orders)
        self.open_orders.clear()

    # ----------------------------------------------------------------------------------
    # Helpers for strategies
    # ----------------------------------------------------------------------------------

    @property
    def mid(self) -> float | None:
        """Midpoint of the best bid and ask, or ``None`` if either side is empty.

        A float, so not directly usable as a price; use ``fair_price()`` for an int.
        """
        if self.best_bid is None or self.best_ask is None:
            return None
        return (self.best_bid + self.best_ask) / 2

    def mark(self) -> int:
        """Return the exchange's live mark: last trade price, else the reference price.

        This is what positions are valued at while trading, and what the price band is
        centred on. ``welcome`` carries the last trade, so this is right even straight
        after a (re)connect. (After the close the exchange values positions at a closing
        VWAP instead; see docs/PROTOCOL.md.)
        """
        return self.last_trade if self.last_trade is not None else self.reference_price

    def fair_price(self) -> int:
        """Estimate value for strategy purposes: the floor of the mid, else ``mark()``.

        Unlike ``mark()`` this reacts to quotes, not just trades.
        """
        bid, ask = self.best_bid, self.best_ask
        if bid is not None and ask is not None:
            return (bid + ask) // 2
        return self.mark()

    def clamp_to_band(self, price: int) -> int:
        """Nearest price inside the band around the last mark this bot has seen (>= 1).

        The exchange checks each order against the mark *when it processes the order*. A
        trade still in flight, including one caused by this bot's own earlier order in the
        same callback, can move the band; so this avoids ``invalid_price`` rejects in the
        steady state but cannot guarantee it. Don't cross the book if you rely on it.
        """
        if self.price_band is not None:
            center = self.mark()
            price = max(center - self.price_band, min(center + self.price_band, price))
        return max(1, price)

    def open_quantity(self, side: Side) -> int:
        """Remaining quantity on ``side`` of live orders *and* unconfirmed cancels."""
        live = sum(o.remaining for o in self.open_orders.values() if o.side is side)
        pending = sum(o.remaining for o in self.pending_cancels.values() if o.side is side)
        return live + pending

    def room(self, side: Side) -> int:
        """How much more can be ordered on ``side`` without breaching the position limit.

        Mirrors the exchange's worst-case check, so orders sized within ``room`` are never
        rejected for ``position_limit``.
        """
        if side is Side.BUY:
            return max(0, self.position_limit - self.position - self.open_quantity(side))
        return max(0, self.position_limit + self.position - self.open_quantity(side))

    # ----------------------------------------------------------------------------------
    # Running
    # ----------------------------------------------------------------------------------

    async def run(
        self, host: str = "127.0.0.1", port: int = 7001, token: str | None = None
    ) -> None:
        """Connect and process messages until the connection closes.

        Returns normally on any disconnect (clean or abrupt). The same instance can be run
        again to reconnect; per-connection state is reset at the start of each run.
        """
        client = await self._connect(host, port, token)
        self.bind(client, client.welcome)
        timer = asyncio.create_task(self._timer_loop(client))
        try:
            self._call(self.on_start)
            await client.flush()
            while True:
                try:
                    message = await client.recv()
                except (MessageError, PayloadError) as exc:
                    log.warning("%s: ignoring malformed server message: %s", self.name, exc)
                    continue
                if message is None:
                    break
                self.handle(message)
                await client.flush()
        except (FrameError, ConnectionError, OSError) as exc:
            log.info("%s: disconnected: %s", self.name, exc)
        finally:
            timer.cancel()
            with contextlib.suppress(asyncio.CancelledError, ConnectionError, OSError):
                await timer
            with contextlib.suppress(ConnectionError, OSError):
                await client.close()
            self._client = None

    async def _connect(self, host: str, port: int, token: str | None) -> ExchangeClient:
        """Connect, retrying briefly if the server is momentarily full.

        ``server_full`` can happen when many bots connect in the same instant (the server
        evicts the oldest pending handshake). Anything else (bad token, name in use) is a
        real error and is raised at once.
        """
        for attempt in range(CONNECT_RETRIES):
            try:
                return await ExchangeClient.connect(host, port, self.name, token)
            except ConnectionRejectedError as exc:
                if exc.error.reason is not RejectCode.SERVER_FULL or attempt == CONNECT_RETRIES - 1:
                    raise
                await asyncio.sleep(0.05 * 2**attempt)
        raise AssertionError("unreachable")  # pragma: no cover

    def bind(self, client: OrderSender, welcome: Welcome) -> None:
        """Attach an order sender and apply ``welcome``, resetting per-connection state.

        ``run()`` calls this. Tests (and backtests) can call it with a fake sender and then
        drive the strategy through ``handle()`` without any network.
        """
        self._reset_connection_state()
        self._client = client
        self.handle(welcome)

    def handle(self, message: ServerMessage) -> None:
        """Update local state from ``message`` and invoke the matching callback."""
        handler = getattr(self, f"_on_{message.TYPE}", None)
        if handler is not None:
            handler(message)

    # ----------------------------------------------------------------------------------
    # Internals: per-message state updates
    # ----------------------------------------------------------------------------------

    def _on_welcome(self, m: Welcome) -> None:
        self.position, self.cash = m.position, m.cash
        self.position_limit = m.position_limit
        self.max_open_orders = m.max_open_orders
        self.reference_price = m.reference_price
        self.price_band = m.price_band
        self.last_trade = m.last_trade
        self.session_open = m.session_open

    def _on_book(self, m: BookUpdate) -> None:
        self.best_bid, self.bid_size = m.bid_price, m.bid_quantity
        self.best_ask, self.ask_size = m.ask_price, m.ask_quantity
        self._call(self.on_book, m)

    def _on_trade(self, m: Trade) -> None:
        self.last_trade = m.price
        self._call(self.on_trade, m)

    def _on_fill(self, m: FillReport) -> None:
        self.position, self.cash = m.position, m.cash
        # The exchange sends a fill *before* the matching trade broadcast; the trade's price
        # is already the exchange's mark, so update it now and on_fill sees the current mark.
        self.last_trade = m.price
        for book in (self.open_orders, self.pending_cancels):
            order = book.get(m.client_order_id)
            if order is not None:
                order.remaining = m.remaining
                if m.remaining == 0:
                    del book[m.client_order_id]
        self._call(self.on_fill, m)

    def _on_ack(self, m: Ack) -> None:
        order = self.open_orders.get(m.client_order_id)
        if order is not None:
            order.acked = True
        self._call(self.on_ack, m)

    def _on_cancelled(self, m: Cancelled) -> None:
        self.open_orders.pop(m.client_order_id, None)
        self.pending_cancels.pop(m.client_order_id, None)
        self._call(self.on_cancelled, m)

    def _on_reject(self, m: Reject) -> None:
        coid = m.client_order_id
        if coid is not None:
            # In open_orders, a reject can only be for the new order itself (cancel() moves
            # an order to pending_cancels first, so cancel rejects never land here).
            self.open_orders.pop(coid, None)
            # A reject for a cancel-pending order means it is gone either way: the order
            # itself was refused (it never existed), or the cancel found nothing (its final
            # fill was sent before this reject, so it is already counted in position).
            self.pending_cancels.pop(coid, None)
        self._call(self.on_reject, m)

    def _on_session(self, m: SessionState) -> None:
        self.session_open = m.open
        self._call(self.on_session, m.open)

    def _on_error(self, m: Error) -> None:
        log.error("%s: exchange error %s: %s", self.name, m.reason, m.detail)
        self._call(self.on_error, m)

    # ----------------------------------------------------------------------------------
    # Internals: plumbing
    # ----------------------------------------------------------------------------------

    def _reset_connection_state(self) -> None:
        # The server cancels resting orders on disconnect without telling a gone client,
        # so nothing about orders or the book can be carried across connections.
        self.open_orders = {}
        self.pending_cancels = {}
        self.best_bid = None
        self.best_ask = None
        self.bid_size = 0
        self.ask_size = 0
        self.last_trade = None

    def _require_client(self) -> OrderSender:
        if self._client is None:
            raise RuntimeError("bot is not connected")
        return self._client

    async def _timer_loop(self, client: ExchangeClient) -> None:
        while True:
            await asyncio.sleep(self.timer_interval)
            if self.session_open and self._client is client:
                self._call(self.on_timer)
                await client.flush()

    def _call(self, callback: Callable[..., None], *args: object) -> None:
        """Invoke a strategy callback; a bug in a strategy is logged, not fatal."""
        try:
            callback(*args)
        except Exception:
            log.exception("%s: error in %s", self.name, getattr(callback, "__name__", callback))
