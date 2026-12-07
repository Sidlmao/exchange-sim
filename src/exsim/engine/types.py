"""Value types shared by the matching engine and its callers.

Prices are integer ticks and quantities are integer units. Floats never enter the engine,
so there is no rounding and two runs with the same inputs produce identical outputs.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class Side(StrEnum):
    """Which side of the book an order is on."""

    BUY = "buy"
    SELL = "sell"

    @property
    def opposite(self) -> Side:
        """Return the other side."""
        return Side.SELL if self is Side.BUY else Side.BUY


class OrderType(StrEnum):
    """Supported order types."""

    LIMIT = "limit"
    MARKET = "market"


class CancelReason(StrEnum):
    """Why an order (or the unfilled part of one) left the book."""

    USER = "user"
    """The owner asked for it."""
    UNFILLED = "unfilled"
    """A market order could not be fully filled; market orders never rest."""
    SELF_TRADE = "self_trade"
    """The incoming order would have traded with a resting order from the same owner."""


class RejectReason(StrEnum):
    """Why the engine refused a request outright."""

    INVALID_QUANTITY = "invalid_quantity"
    INVALID_PRICE = "invalid_price"
    UNKNOWN_ORDER = "unknown_order"
    NOT_OWNER = "not_owner"


# --------------------------------------------------------------------------------------
# Events. Every engine call returns a list of these, in the order they happened.
# --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class OrderAccepted:
    """A new order passed validation and entered matching."""

    order_id: int
    owner: str
    side: Side
    order_type: OrderType
    price: int | None
    quantity: int


@dataclass(frozen=True, slots=True)
class OrderRejected:
    """A request was refused; the book is unchanged."""

    order_id: int
    owner: str
    reason: RejectReason


@dataclass(frozen=True, slots=True)
class Fill:
    """One execution between an incoming (taker) order and a resting (maker) order.

    The trade always happens at the maker's price.
    """

    taker_order_id: int
    maker_order_id: int
    taker_owner: str
    maker_owner: str
    taker_side: Side
    price: int
    quantity: int
    taker_remaining: int
    maker_remaining: int

    @property
    def buyer(self) -> str:
        """Owner on the buy side of this trade."""
        return self.taker_owner if self.taker_side is Side.BUY else self.maker_owner

    @property
    def seller(self) -> str:
        """Owner on the sell side of this trade."""
        return self.maker_owner if self.taker_side is Side.BUY else self.taker_owner


@dataclass(frozen=True, slots=True)
class OrderCancelled:
    """An order, or its unfilled remainder, was removed and will not trade again."""

    order_id: int
    owner: str
    side: Side
    remaining: int
    reason: CancelReason


@dataclass(frozen=True, slots=True)
class OrderRested:
    """The unfilled remainder of a limit order was added to the book."""

    order_id: int
    owner: str
    side: Side
    price: int
    remaining: int


type Event = OrderAccepted | OrderRejected | Fill | OrderCancelled | OrderRested


# --------------------------------------------------------------------------------------
# Read-only snapshots.
# --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TopOfBook:
    """Best bid and ask with the total quantity resting at each. ``None`` means empty."""

    bid_price: int | None
    bid_quantity: int
    ask_price: int | None
    ask_quantity: int


@dataclass(frozen=True, slots=True)
class BookDepth:
    """Aggregated price levels, best first on each side, as ``(price, quantity)`` pairs."""

    bids: tuple[tuple[int, int], ...]
    asks: tuple[tuple[int, int], ...]


@dataclass(frozen=True, slots=True)
class OrderView:
    """An immutable copy of a resting order's state."""

    order_id: int
    owner: str
    side: Side
    price: int
    quantity: int
    remaining: int
    sequence: int
