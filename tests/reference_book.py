"""A deliberately naive order book used as an oracle in property tests.

It stores resting orders in a flat list and re-sorts candidates on every match. It is too
slow for real use but simple enough to check by reading, which is the point: if the real
engine produces the same events for every input sequence, it implements the same rules.
"""

from __future__ import annotations

from dataclasses import dataclass

from exsim.engine import (
    CancelReason,
    Event,
    Fill,
    OrderAccepted,
    OrderCancelled,
    OrderRejected,
    OrderRested,
    OrderType,
    RejectReason,
    Side,
)


@dataclass
class _Order:
    order_id: int
    owner: str
    side: Side
    price: int
    quantity: int
    remaining: int
    seq: int


class ReferenceBook:
    """Oracle implementation of the engine's documented rules."""

    def __init__(self) -> None:
        self.orders: list[_Order] = []
        self.next_id = 1
        self.next_seq = 1

    def submit(
        self, owner: str, side: Side, order_type: OrderType, price: int | None, qty: int
    ) -> list[Event]:
        order_id = self.next_id
        self.next_id += 1
        if qty <= 0:
            return [OrderRejected(order_id, owner, RejectReason.INVALID_QUANTITY)]
        if order_type is OrderType.LIMIT and (price is None or price <= 0):
            return [OrderRejected(order_id, owner, RejectReason.INVALID_PRICE)]
        limit = price if order_type is OrderType.LIMIT else None
        events: list[Event] = [OrderAccepted(order_id, owner, side, order_type, limit, qty)]

        def crosses(o: _Order) -> bool:
            if o.side is side:
                return False
            if limit is None:
                return True
            return o.price <= limit if side is Side.BUY else o.price >= limit

        def priority(o: _Order) -> tuple[int, int]:
            # Best price first (lowest ask / highest bid), then earliest.
            return (o.price if side is Side.BUY else -o.price, o.seq)

        remaining = qty
        for maker in sorted(filter(crosses, self.orders), key=priority):
            if remaining == 0:
                break
            if maker.owner == owner:
                events.append(
                    OrderCancelled(order_id, owner, side, remaining, CancelReason.SELF_TRADE)
                )
                self.orders = [o for o in self.orders if o.remaining > 0]
                return events
            traded = min(remaining, maker.remaining)
            remaining -= traded
            maker.remaining -= traded
            events.append(
                Fill(
                    order_id,
                    maker.order_id,
                    owner,
                    maker.owner,
                    side,
                    maker.price,
                    traded,
                    remaining,
                    maker.remaining,
                )
            )
        self.orders = [o for o in self.orders if o.remaining > 0]

        if remaining > 0:
            if limit is None:
                events.append(
                    OrderCancelled(order_id, owner, side, remaining, CancelReason.UNFILLED)
                )
            else:
                self.orders.append(
                    _Order(order_id, owner, side, limit, qty, remaining, self.next_seq)
                )
                self.next_seq += 1
                events.append(OrderRested(order_id, owner, side, limit, remaining))
        return events

    def cancel(self, order_id: int, owner: str) -> list[Event]:
        for o in self.orders:
            if o.order_id == order_id:
                if o.owner != owner:
                    return [OrderRejected(order_id, owner, RejectReason.NOT_OWNER)]
                self.orders.remove(o)
                return [OrderCancelled(order_id, owner, o.side, o.remaining, CancelReason.USER)]
        return [OrderRejected(order_id, owner, RejectReason.UNKNOWN_ORDER)]

    def cancel_all(self, owner: str) -> list[Event]:
        events: list[Event] = []
        for o in sorted((o for o in self.orders if o.owner == owner), key=lambda o: o.seq):
            events.extend(self.cancel(o.order_id, owner))
        return events
