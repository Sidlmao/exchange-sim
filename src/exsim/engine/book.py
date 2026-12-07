"""The order book data structure: two sides of price levels plus an order-id index.

This module only stores and retrieves orders. Matching rules live in ``matching.py``.
"""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Iterator

from exsim.engine.price_level import PriceLevel, RestingOrder
from exsim.engine.types import Side


class BookSide:
    """One side of the book: price levels kept in a sorted list with the best price last.

    Bids are keyed by ``price`` and asks by ``-price``, so for both sides the best level is at
    the end of ``_keys``. Removing the best level, the most common removal, is then a
    ``list.pop()`` with no element shifting. Inserting a new level is a binary search plus a
    memmove over the number of *distinct prices*, which is small in practice.
    """

    __slots__ = ("_keys", "_levels", "_sign", "side")

    def __init__(self, side: Side) -> None:
        self.side = side
        self._sign = 1 if side is Side.BUY else -1
        self._levels: dict[int, PriceLevel] = {}
        self._keys: list[int] = []

    def best(self) -> PriceLevel | None:
        """Return the best (highest bid / lowest ask) level, or ``None`` if empty."""
        if not self._keys:
            return None
        return self._levels[self._keys[-1] * self._sign]

    def add(self, order: RestingOrder) -> None:
        """Append ``order`` to the back of its price level, creating the level if needed."""
        if order.level is not None:
            # Checked before any mutation so a failed add never leaves an empty level behind.
            raise ValueError(f"order {order.order_id} is already in a level")
        level = self._levels.get(order.price)
        if level is None:
            level = PriceLevel(order.price)
            self._levels[order.price] = level
            key = order.price * self._sign
            keys = self._keys
            if not keys or key > keys[-1]:
                keys.append(key)
            else:
                keys.insert(bisect_left(keys, key), key)
        level.append(order)

    def remove(self, order: RestingOrder) -> None:
        """Remove ``order`` from its level, deleting the level if it becomes empty."""
        level = order.level
        if level is None:
            raise ValueError(f"order {order.order_id} is not resting")
        level.remove(order)
        if not level:
            self._drop_level(level.price)

    def _drop_level(self, price: int) -> None:
        del self._levels[price]
        key = price * self._sign
        keys = self._keys
        if keys[-1] == key:
            keys.pop()
        else:
            idx = bisect_left(keys, key)
            del keys[idx]

    def levels(self) -> Iterator[PriceLevel]:
        """Iterate levels from best to worst."""
        sign = self._sign
        for key in reversed(self._keys):
            yield self._levels[key * sign]

    def __len__(self) -> int:
        """Return the number of distinct price levels."""
        return len(self._keys)


class OrderBook:
    """Both sides of a single instrument's book plus an index from order id to order."""

    __slots__ = ("_by_owner", "_open_qty", "_orders", "asks", "bids")

    def __init__(self) -> None:
        self.bids = BookSide(Side.BUY)
        self.asks = BookSide(Side.SELL)
        self._orders: dict[int, RestingOrder] = {}
        self._by_owner: dict[str, dict[int, RestingOrder]] = {}
        self._open_qty: dict[tuple[str, Side], int] = {}

    def side(self, side: Side) -> BookSide:
        """Return the ``BookSide`` for ``side``."""
        return self.bids if side is Side.BUY else self.asks

    def add(self, order: RestingOrder) -> None:
        """Insert a resting order."""
        if order.order_id in self._orders:
            raise ValueError(f"duplicate order id {order.order_id}")
        self.side(order.side).add(order)
        self._orders[order.order_id] = order
        self._by_owner.setdefault(order.owner, {})[order.order_id] = order
        self._adjust_open(order.owner, order.side, order.remaining)

    def remove(self, order: RestingOrder) -> None:
        """Remove a resting order entirely."""
        self.side(order.side).remove(order)
        del self._orders[order.order_id]
        owned = self._by_owner[order.owner]
        del owned[order.order_id]
        if not owned:
            del self._by_owner[order.owner]
        self._adjust_open(order.owner, order.side, -order.remaining)

    def reduce(self, order: RestingOrder, quantity: int) -> None:
        """Reduce a resting order's remaining quantity without changing its priority."""
        level = order.level
        if level is None:
            raise ValueError(f"order {order.order_id} is not resting")
        level.reduce(order, quantity)
        self._adjust_open(order.owner, order.side, -quantity)

    def open_quantity(self, owner: str, side: Side) -> int:
        """Total remaining quantity of ``owner``'s resting orders on ``side``."""
        return self._open_qty.get((owner, side), 0)

    def _adjust_open(self, owner: str, side: Side, delta: int) -> None:
        key = (owner, side)
        value = self._open_qty.get(key, 0) + delta
        if value:
            self._open_qty[key] = value
        else:
            self._open_qty.pop(key, None)

    def get(self, order_id: int) -> RestingOrder | None:
        """Look up a resting order by id."""
        return self._orders.get(order_id)

    def orders_of(self, owner: str) -> list[RestingOrder]:
        """Resting orders belonging to ``owner``, oldest first.

        The per-owner dict is insertion ordered and each order is inserted exactly once, when
        it rests, so its iteration order is already arrival order. No sort needed.
        """
        return list(self._by_owner.get(owner, {}).values())

    def __len__(self) -> int:
        """Return the number of resting orders."""
        return len(self._orders)

    def __contains__(self, order_id: object) -> bool:
        return order_id in self._orders
