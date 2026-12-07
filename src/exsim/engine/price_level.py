"""A single price level: a FIFO queue of resting orders with O(1) append and removal."""

from __future__ import annotations

from collections.abc import Iterator

from exsim.engine.types import Side


class RestingOrder:
    """Mutable state of an order that is resting in the book.

    ``prev``/``next`` make this an intrusive doubly linked list node, so a cancel can unlink
    the order from the middle of its level in O(1) without searching.
    """

    __slots__ = (
        "level",
        "next",
        "order_id",
        "owner",
        "prev",
        "price",
        "quantity",
        "remaining",
        "sequence",
        "side",
    )

    def __init__(
        self,
        order_id: int,
        owner: str,
        side: Side,
        price: int,
        quantity: int,
        remaining: int,
        sequence: int,
    ) -> None:
        self.order_id = order_id
        self.owner = owner
        self.side = side
        self.price = price
        self.quantity = quantity
        self.remaining = remaining
        self.sequence = sequence
        self.prev: RestingOrder | None = None
        self.next: RestingOrder | None = None
        self.level: PriceLevel | None = None


class PriceLevel:
    """All resting orders at one price on one side, oldest first.

    Keeps a running ``total_quantity`` so top-of-book and depth queries never walk the queue.
    """

    __slots__ = ("count", "head", "price", "tail", "total_quantity")

    def __init__(self, price: int) -> None:
        self.price = price
        self.head: RestingOrder | None = None
        self.tail: RestingOrder | None = None
        self.total_quantity = 0
        self.count = 0

    def append(self, order: RestingOrder) -> None:
        """Add ``order`` at the back of the queue (lowest time priority)."""
        if order.level is not None:
            raise ValueError(f"order {order.order_id} is already in a level")
        order.level = self
        order.prev = self.tail
        order.next = None
        if self.tail is None:
            self.head = order
        else:
            self.tail.next = order
        self.tail = order
        self.total_quantity += order.remaining
        self.count += 1

    def remove(self, order: RestingOrder) -> None:
        """Unlink ``order`` from anywhere in the queue."""
        if order.level is not self:
            raise ValueError(f"order {order.order_id} is not in level {self.price}")
        if order.prev is None:
            self.head = order.next
        else:
            order.prev.next = order.next
        if order.next is None:
            self.tail = order.prev
        else:
            order.next.prev = order.prev
        self.total_quantity -= order.remaining
        self.count -= 1
        order.prev = order.next = None
        order.level = None

    def reduce(self, order: RestingOrder, quantity: int) -> None:
        """Reduce a resting order's remaining quantity in place (it keeps its priority).

        The order must stay non-empty: an order that is fully consumed must be removed with
        ``remove`` so a level never contains a zero-quantity order.
        """
        if order.level is not self:
            raise ValueError(f"order {order.order_id} is not in level {self.price}")
        if not 0 < quantity < order.remaining:
            raise ValueError(f"cannot reduce {order.remaining} by {quantity}")
        order.remaining -= quantity
        self.total_quantity -= quantity

    def __iter__(self) -> Iterator[RestingOrder]:
        node = self.head
        while node is not None:
            yield node
            node = node.next

    def __len__(self) -> int:
        return self.count

    def __bool__(self) -> bool:
        return self.count > 0
