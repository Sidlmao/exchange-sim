"""Property-based tests for the matching engine.

A hypothesis state machine sends random sequences of limit orders, market orders, cancels
and mass cancels to both the real engine and the naive ``ReferenceBook``. After every step
it checks that:

* both produced exactly the same events (this is the price-time priority check: the
  reference picks makers by sorting on (price, arrival) and nothing else);
* the book is never crossed;
* no order is ever filled for more than its quantity, and every order's quantity is fully
  accounted for as filled + resting + cancelled;
* positions across all owners sum to zero, and cash does too;
* the book's cached aggregates (level totals, open quantity per owner) match its contents;
* resting orders are in priority order, and their sequence numbers equal the reference's
  (which assigns them independently, on resting).
"""

from __future__ import annotations

from collections import defaultdict

from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from exsim.engine import (
    Event,
    Fill,
    MatchingEngine,
    OrderAccepted,
    OrderCancelled,
    OrderRested,
    OrderType,
    Side,
)
from tests.reference_book import ReferenceBook

OWNERS = st.sampled_from(["alice", "bob", "carol", "dave"])
SIDES = st.sampled_from([Side.BUY, Side.SELL])
# A narrow price band forces lots of crossing, sweeping and same-level queuing.
PRICES = st.integers(min_value=95, max_value=105)
QUANTITIES = st.integers(min_value=1, max_value=20)


class EngineMachine(RuleBasedStateMachine):
    # Multipliers applied to drawn prices/quantities; the wide subclass below uses large
    # ones so magnitude-dependent bugs (e.g. caps or overflow-style mistakes) are exercised.
    price_mult = 1
    qty_mult = 1

    def __init__(self) -> None:
        super().__init__()
        self.engine = MatchingEngine()
        self.ref = ReferenceBook()
        self.order_qty: dict[int, int] = {}
        self.filled: dict[int, int] = defaultdict(int)
        self.cancelled: dict[int, int] = defaultdict(int)
        self.position: dict[str, int] = defaultdict(int)
        self.cash: dict[str, int] = defaultdict(int)
        self.seen_ids: list[int] = []
        # Independently tracked: limit price of every accepted order, and the orders this
        # test believes are resting (from OrderRested minus fills/cancels).
        self.limit_price: dict[int, int | None] = {}
        self.resting_price: dict[int, int] = {}
        self.resting_side: dict[int, Side] = {}

    # -- rules ---------------------------------------------------------------------------

    @rule(owner=OWNERS, side=SIDES, price=PRICES, qty=QUANTITIES)
    def limit(self, owner: str, side: Side, price: int, qty: int) -> None:
        price, qty = price * self.price_mult, qty * self.qty_mult
        got = self.engine.submit_limit(owner, side, price, qty)
        want = self.ref.submit(owner, side, OrderType.LIMIT, price, qty)
        self._apply(got, want)

    @rule(owner=OWNERS, side=SIDES, qty=QUANTITIES)
    def market(self, owner: str, side: Side, qty: int) -> None:
        qty *= self.qty_mult
        got = self.engine.submit_market(owner, side, qty)
        want = self.ref.submit(owner, side, OrderType.MARKET, None, qty)
        self._apply(got, want)

    @rule(owner=OWNERS, side=SIDES, price=st.integers(-2, 0), qty=QUANTITIES)
    def invalid_price(self, owner: str, side: Side, price: int, qty: int) -> None:
        got = self.engine.submit_limit(owner, side, price, qty)
        want = self.ref.submit(owner, side, OrderType.LIMIT, price, qty)
        self._apply(got, want)

    @rule(owner=OWNERS, side=SIDES, price=st.integers(-2, 105), qty=st.integers(-2, 0))
    def invalid_quantity(self, owner: str, side: Side, price: int, qty: int) -> None:
        got = self.engine.submit_limit(owner, side, price, qty)
        want = self.ref.submit(owner, side, OrderType.LIMIT, price, qty)
        self._apply(got, want)

    @rule(owner=OWNERS, side=SIDES, qty=st.integers(-2, 0))
    def invalid_market(self, owner: str, side: Side, qty: int) -> None:
        got = self.engine.submit_market(owner, side, qty)
        want = self.ref.submit(owner, side, OrderType.MARKET, None, qty)
        self._apply(got, want)

    @rule(data=st.data(), owner=OWNERS)
    def cancel(self, data: st.DataObject, owner: str) -> None:
        # Mostly ids we have seen (live, filled or cancelled), sometimes ids never issued.
        candidates = st.integers(1, 10_000)
        if self.seen_ids:
            candidates = st.one_of(st.sampled_from(self.seen_ids), candidates)
        order_id = data.draw(candidates)
        self._apply(self.engine.cancel(order_id, owner), self.ref.cancel(order_id, owner))

    @rule(data=st.data())
    def cancel_live(self, data: st.DataObject) -> None:
        # Cancels that actually remove a resting order, by its owner, from any queue
        # position (head, middle, tail). Random ids above mostly hit dead orders.
        live = [o for s in Side for o in self.engine.resting_orders(s)]
        if not live:
            return
        o = data.draw(st.sampled_from(live))
        self._apply(self.engine.cancel(o.order_id, o.owner), self.ref.cancel(o.order_id, o.owner))

    @rule(data=st.data())
    def cancel_replace(self, data: st.DataObject) -> None:
        # Cancel a live order and resubmit it at the same price: it loses its place and
        # rejoins the back of the same level (remove-then-append on one queue).
        live = [o for s in Side for o in self.engine.resting_orders(s)]
        if not live:
            return
        o = data.draw(st.sampled_from(live))
        self._apply(self.engine.cancel(o.order_id, o.owner), self.ref.cancel(o.order_id, o.owner))
        got = self.engine.submit_limit(o.owner, o.side, o.price, o.remaining)
        want = self.ref.submit(o.owner, o.side, OrderType.LIMIT, o.price, o.remaining)
        self._apply(got, want)

    @rule(owner=OWNERS)
    def cancel_all(self, owner: str) -> None:
        self._apply(self.engine.cancel_all(owner), self.ref.cancel_all(owner))

    # -- bookkeeping ---------------------------------------------------------------------

    def _apply(self, got: list[Event], want: list[Event]) -> None:
        assert got == want
        for e in got:
            if isinstance(e, OrderAccepted):
                self.order_qty[e.order_id] = e.quantity
                self.limit_price[e.order_id] = e.price
                self.seen_ids.append(e.order_id)
            elif isinstance(e, OrderRested):
                self.resting_price[e.order_id] = e.price
                self.resting_side[e.order_id] = e.side
            elif isinstance(e, Fill):
                assert e.quantity > 0
                # The maker must be a resting order on the other side, and the trade must
                # print at its price, within the taker's limit.
                assert e.maker_order_id in self.resting_price, "fill against non-resting order"
                assert self.resting_side[e.maker_order_id] is not e.taker_side
                assert e.price == self.resting_price[e.maker_order_id]
                limit = self.limit_price[e.taker_order_id]
                if limit is not None:
                    assert e.price <= limit if e.taker_side is Side.BUY else e.price >= limit
                if e.maker_remaining == 0:
                    del self.resting_price[e.maker_order_id]
                self.filled[e.taker_order_id] += e.quantity
                self.filled[e.maker_order_id] += e.quantity
                self.position[e.buyer] += e.quantity
                self.position[e.seller] -= e.quantity
                self.cash[e.buyer] -= e.quantity * e.price
                self.cash[e.seller] += e.quantity * e.price
                assert e.buyer != e.seller, "self-trade slipped through"
            elif isinstance(e, OrderCancelled):
                assert e.remaining > 0
                self.cancelled[e.order_id] += e.remaining
                self.resting_price.pop(e.order_id, None)

    # -- invariants ----------------------------------------------------------------------

    @invariant()
    def book_never_crossed(self) -> None:
        bid, ask = self.engine.best_bid(), self.engine.best_ask()
        if bid is not None and ask is not None:
            assert bid < ask

    @invariant()
    def fills_never_exceed_quantity_and_quantity_is_conserved(self) -> None:
        resting = {o.order_id: o.remaining for s in Side for o in self.engine.resting_orders(s)}
        for order_id, qty in self.order_qty.items():
            assert self.filled[order_id] <= qty
            total = self.filled[order_id] + self.cancelled[order_id] + resting.get(order_id, 0)
            assert total == qty, f"order {order_id}: {total} accounted of {qty}"

    @invariant()
    def positions_and_cash_sum_to_zero(self) -> None:
        # Note: for a single fill this holds by construction (+q to the buyer, -q to the
        # seller). It is kept as a guard on the bookkeeping above; the checks that can
        # actually catch engine bugs are the oracle comparison and per-fill assertions.
        assert sum(self.position.values()) == 0
        assert sum(self.cash.values()) == 0

    @invariant()
    def tracked_resting_set_matches_engine(self) -> None:
        live = {o.order_id for s in Side for o in self.engine.resting_orders(s)}
        assert live == set(self.resting_price)

    @invariant()
    def price_time_priority_in_book(self) -> None:
        for side in Side:
            orders = self.engine.resting_orders(side)
            keys = [(-o.price if side is Side.BUY else o.price, o.sequence) for o in orders]
            assert keys == sorted(keys)
            assert len(set(keys)) == len(keys)

    @invariant()
    def aggregates_match_contents(self) -> None:
        depth = self.engine.depth(1_000)
        for n in (0, 1, 2, 3):
            partial = self.engine.depth(n)
            assert (partial.bids, partial.asks) == (depth.bids[:n], depth.asks[:n])
        for side, levels in ((Side.BUY, depth.bids), (Side.SELL, depth.asks)):
            totals: dict[int, int] = defaultdict(int)
            open_qty: dict[str, int] = defaultdict(int)
            for o in self.engine.resting_orders(side):
                assert o.side is side
                assert 0 < o.remaining <= o.quantity
                assert o.quantity == self.order_qty[o.order_id]
                assert self.engine.get_order(o.order_id) == o
                totals[o.price] += o.remaining
                open_qty[o.owner] += o.remaining
            assert dict(levels) == dict(totals)
            for owner in ("alice", "bob", "carol", "dave"):
                assert self.engine.open_quantity(owner, side) == open_qty[owner]
        top = self.engine.top_of_book()
        assert (top.bid_price, top.bid_quantity) == (depth.bids[0] if depth.bids else (None, 0))
        assert (top.ask_price, top.ask_quantity) == (depth.asks[0] if depth.asks else (None, 0))

    @invariant()
    def resting_events_match_reference_state(self) -> None:
        mine = sorted(
            (o.order_id, o.owner, o.side, o.price, o.quantity, o.remaining, o.sequence)
            for s in Side
            for o in self.engine.resting_orders(s)
        )
        theirs = sorted(
            (o.order_id, o.owner, o.side, o.price, o.quantity, o.remaining, o.seq)
            for o in self.ref.orders
        )
        assert mine == theirs


EngineMachine.TestCase.settings = settings(max_examples=300, stateful_step_count=60)
TestEngineMachine = EngineMachine.TestCase


class WideEngineMachine(EngineMachine):
    """Same machine with prices around 10^7 and quantities up to ~10^6."""

    price_mult = 100_003
    qty_mult = 50_021


WideEngineMachine.TestCase.settings = settings(max_examples=100, stateful_step_count=60)
TestWideEngineMachine = WideEngineMachine.TestCase


def test_rested_event_only_for_limit_orders() -> None:
    """Sanity check on the event vocabulary used above."""
    e = MatchingEngine()
    assert not any(isinstance(x, OrderRested) for x in e.submit_market("a", Side.BUY, 1))
