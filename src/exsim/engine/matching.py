"""Price-time priority matching for a single instrument.

The engine is a deterministic state machine: no clocks, no randomness, no I/O. Each call
returns the list of events it produced, in order. Callers (the exchange layer, tests,
benchmarks) decide what to do with those events.
"""

from __future__ import annotations

from exsim.engine.book import OrderBook
from exsim.engine.price_level import RestingOrder
from exsim.engine.types import (
    BookDepth,
    CancelReason,
    Event,
    Fill,
    OrderAccepted,
    OrderCancelled,
    OrderRejected,
    OrderRested,
    OrderType,
    OrderView,
    RejectReason,
    Side,
    TopOfBook,
)


class MatchingEngine:
    """A limit order book with price-time priority matching.

    Rules:

    * An incoming order trades against the best-priced opposite orders first, and among
      orders at the same price, the earliest first.
    * Trades execute at the resting (maker) order's price.
    * A limit order's unfilled remainder rests in the book. A market order's unfilled
      remainder is cancelled (``CancelReason.UNFILLED``); market orders never rest.
    * Self-trade prevention, "cancel newest": if the next resting order to match belongs to
      the incoming order's owner, matching stops and the incoming order's remainder is
      cancelled (``CancelReason.SELF_TRADE``). The resting order is untouched.
    * Order ids are assigned by the engine, starting at 1, one per submission (including
      rejected ones), so ids are unique and replay identically.
    """

    __slots__ = ("_book", "_next_id", "_next_seq")

    def __init__(self) -> None:
        self._book = OrderBook()
        self._next_id = 1
        self._next_seq = 1

    # ----------------------------------------------------------------------------------
    # Commands
    # ----------------------------------------------------------------------------------

    def submit_limit(self, owner: str, side: Side, price: int, quantity: int) -> list[Event]:
        """Submit a limit order. It matches what it can and rests the remainder."""
        _check_types(owner, side, quantity, price)
        order_id = self._take_id()
        if quantity <= 0:
            return [OrderRejected(order_id, owner, RejectReason.INVALID_QUANTITY)]
        if price <= 0:
            return [OrderRejected(order_id, owner, RejectReason.INVALID_PRICE)]
        events: list[Event] = [
            OrderAccepted(order_id, owner, side, OrderType.LIMIT, price, quantity)
        ]
        remaining, self_traded = self._match(order_id, owner, side, price, quantity, events)
        if remaining > 0 and not self_traded:
            seq = self._next_seq
            self._next_seq += 1
            self._book.add(RestingOrder(order_id, owner, side, price, quantity, remaining, seq))
            events.append(OrderRested(order_id, owner, side, price, remaining))
        return events

    def submit_market(self, owner: str, side: Side, quantity: int) -> list[Event]:
        """Submit a market order. Whatever cannot fill immediately is cancelled."""
        _check_types(owner, side, quantity)
        order_id = self._take_id()
        if quantity <= 0:
            return [OrderRejected(order_id, owner, RejectReason.INVALID_QUANTITY)]
        events: list[Event] = [
            OrderAccepted(order_id, owner, side, OrderType.MARKET, None, quantity)
        ]
        remaining, self_traded = self._match(order_id, owner, side, None, quantity, events)
        if remaining > 0 and not self_traded:
            events.append(OrderCancelled(order_id, owner, side, remaining, CancelReason.UNFILLED))
        return events

    def cancel(self, order_id: int, owner: str) -> list[Event]:
        """Cancel a resting order. Only its owner may cancel it."""
        if type(order_id) is not int or type(owner) is not str:
            raise TypeError("order_id must be an int and owner a str")
        order = self._book.get(order_id)
        if order is None:
            return [OrderRejected(order_id, owner, RejectReason.UNKNOWN_ORDER)]
        if order.owner != owner:
            return [OrderRejected(order_id, owner, RejectReason.NOT_OWNER)]
        remaining = order.remaining
        self._book.remove(order)
        return [OrderCancelled(order_id, owner, order.side, remaining, CancelReason.USER)]

    def cancel_all(self, owner: str) -> list[Event]:
        """Cancel every resting order belonging to ``owner``, oldest first."""
        if type(owner) is not str:
            raise TypeError("owner must be a str")
        events: list[Event] = []
        for order in self._book.orders_of(owner):
            events.extend(self.cancel(order.order_id, owner))
        return events

    # ----------------------------------------------------------------------------------
    # Queries
    # ----------------------------------------------------------------------------------

    def best_bid(self) -> int | None:
        """Highest resting bid price, or ``None``."""
        level = self._book.bids.best()
        return None if level is None else level.price

    def best_ask(self) -> int | None:
        """Lowest resting ask price, or ``None``."""
        level = self._book.asks.best()
        return None if level is None else level.price

    def top_of_book(self) -> TopOfBook:
        """Best bid and ask with aggregate quantity at each."""
        bid = self._book.bids.best()
        ask = self._book.asks.best()
        return TopOfBook(
            bid_price=None if bid is None else bid.price,
            bid_quantity=0 if bid is None else bid.total_quantity,
            ask_price=None if ask is None else ask.price,
            ask_quantity=0 if ask is None else ask.total_quantity,
        )

    def depth(self, levels: int) -> BookDepth:
        """Up to ``levels`` aggregated price levels per side, best first."""
        if type(levels) is not int:
            raise TypeError("levels must be an int")
        if levels < 0:
            raise ValueError("levels must be non-negative")
        return BookDepth(
            bids=_take_levels(self._book, Side.BUY, levels),
            asks=_take_levels(self._book, Side.SELL, levels),
        )

    def get_order(self, order_id: int) -> OrderView | None:
        """Snapshot of a resting order, or ``None`` if it is not resting."""
        if type(order_id) is not int:
            raise TypeError("order_id must be an int")
        order = self._book.get(order_id)
        return None if order is None else _view(order)

    def orders_of(self, owner: str) -> list[OrderView]:
        """Snapshots of ``owner``'s resting orders, oldest first."""
        if type(owner) is not str:
            raise TypeError("owner must be a str")
        return [_view(o) for o in self._book.orders_of(owner)]

    def resting_orders(self, side: Side) -> list[OrderView]:
        """All resting orders on ``side`` in priority order (best price, then oldest)."""
        if not isinstance(side, Side):
            raise TypeError("side must be a Side")
        return [_view(o) for level in self._book.side(side).levels() for o in level]

    def open_quantity(self, owner: str, side: Side) -> int:
        """Total resting quantity ``owner`` has on ``side``."""
        if type(owner) is not str:
            raise TypeError("owner must be a str")
        if not isinstance(side, Side):
            raise TypeError("side must be a Side")
        return self._book.open_quantity(owner, side)

    def __len__(self) -> int:
        """Return the number of resting orders."""
        return len(self._book)

    # ----------------------------------------------------------------------------------
    # Internals
    # ----------------------------------------------------------------------------------

    def _take_id(self) -> int:
        order_id = self._next_id
        self._next_id += 1
        return order_id

    def _match(
        self,
        order_id: int,
        owner: str,
        side: Side,
        limit: int | None,
        quantity: int,
        events: list[Event],
    ) -> tuple[int, bool]:
        """Match an incoming order against the opposite side, appending events.

        ``limit`` is ``None`` for market orders (no price constraint). Returns the unfilled
        quantity and whether matching stopped because of self-trade prevention (in which
        case the remainder has already been cancelled).
        """
        book = self._book
        opposite = book.asks if side is Side.BUY else book.bids
        is_buy = side is Side.BUY
        remaining = quantity
        while remaining > 0:
            level = opposite.best()
            if level is None:
                break
            if limit is not None and (level.price > limit if is_buy else level.price < limit):
                break
            maker = level.head
            assert maker is not None  # a level in the book is never empty
            if maker.owner == owner:
                events.append(
                    OrderCancelled(order_id, owner, side, remaining, CancelReason.SELF_TRADE)
                )
                return remaining, True
            traded = min(remaining, maker.remaining)
            remaining -= traded
            maker_remaining = maker.remaining - traded
            events.append(
                Fill(
                    taker_order_id=order_id,
                    maker_order_id=maker.order_id,
                    taker_owner=owner,
                    maker_owner=maker.owner,
                    taker_side=side,
                    price=level.price,
                    quantity=traded,
                    taker_remaining=remaining,
                    maker_remaining=maker_remaining,
                )
            )
            if maker_remaining == 0:
                book.remove(maker)
            else:
                book.reduce(maker, traded)
        return remaining, False


def _check_types(owner: object, side: object, quantity: object, price: object = 0) -> None:
    """Reject wrongly typed arguments: these are programming errors, not market events.

    ``type(x) is int`` deliberately excludes ``bool`` and ``float``; ``isinstance(side,
    Side)`` excludes the plain string ``"buy"``, which compares equal to ``Side.BUY`` but
    would fail the engine's identity checks and land on the wrong side of the book.
    """
    if type(owner) is not str:
        raise TypeError(f"owner must be a str, not {type(owner).__name__}")
    if not isinstance(side, Side):
        raise TypeError(f"side must be a Side, not {type(side).__name__}")
    if type(quantity) is not int:
        raise TypeError(f"quantity must be an int, not {type(quantity).__name__}")
    if type(price) is not int:
        raise TypeError(f"price must be an int, not {type(price).__name__}")


def _take_levels(book: OrderBook, side: Side, n: int) -> tuple[tuple[int, int], ...]:
    out: list[tuple[int, int]] = []
    for level in book.side(side).levels():
        if len(out) >= n:
            break
        out.append((level.price, level.total_quantity))
    return tuple(out)


def _view(order: RestingOrder) -> OrderView:
    return OrderView(
        order_id=order.order_id,
        owner=order.owner,
        side=order.side,
        price=order.price,
        quantity=order.quantity,
        remaining=order.remaining,
        sequence=order.sequence,
    )
