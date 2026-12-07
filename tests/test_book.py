"""Direct tests of the book data structures, including their error branches."""

import pytest

from exsim.engine.book import BookSide, OrderBook
from exsim.engine.price_level import PriceLevel, RestingOrder
from exsim.engine.types import Side


def order(order_id: int, price: int = 100, qty: int = 5, side: Side = Side.BUY) -> RestingOrder:
    return RestingOrder(order_id, "o", side, price, qty, qty, order_id)


class TestPriceLevel:
    def test_fifo_append_and_middle_remove(self) -> None:
        level = PriceLevel(100)
        a, b, c = order(1), order(2), order(3)
        for o in (a, b, c):
            level.append(o)
        assert [o.order_id for o in level] == [1, 2, 3]
        assert (len(level), level.total_quantity) == (3, 15)
        level.remove(b)
        assert [o.order_id for o in level] == [1, 3]
        level.remove(a)
        level.remove(c)
        assert not level
        assert level.head is None
        assert level.tail is None
        assert level.total_quantity == 0

    def test_append_twice_raises(self) -> None:
        level = PriceLevel(100)
        o = order(1)
        level.append(o)
        with pytest.raises(ValueError, match="already"):
            level.append(o)

    def test_remove_from_wrong_level_raises(self) -> None:
        level, other = PriceLevel(100), PriceLevel(101)
        o = order(1)
        level.append(o)
        with pytest.raises(ValueError, match="not in level"):
            other.remove(o)
        with pytest.raises(ValueError, match="not in level"):
            other.reduce(o, 1)

    @pytest.mark.parametrize("qty", [0, -1, 5, 6])
    def test_reduce_bounds(self, qty: int) -> None:
        """Regression: reducing to zero used to be allowed, leaving an empty order queued."""
        level = PriceLevel(100)
        o = order(1, qty=5)
        level.append(o)
        with pytest.raises(ValueError, match="cannot reduce"):
            level.reduce(o, qty)

    def test_reduce_keeps_position(self) -> None:
        level = PriceLevel(100)
        a, b = order(1), order(2)
        level.append(a)
        level.append(b)
        level.reduce(a, 3)
        assert [(o.order_id, o.remaining) for o in level] == [(1, 2), (2, 5)]
        assert level.total_quantity == 7


class TestBookSide:
    def test_best_is_highest_bid_and_lowest_ask(self) -> None:
        bids, asks = BookSide(Side.BUY), BookSide(Side.SELL)
        for i, p in enumerate((100, 102, 101), start=1):
            bids.add(order(i, price=p))
            asks.add(order(i + 10, price=p, side=Side.SELL))
        best_bid, best_ask = bids.best(), asks.best()
        assert best_bid is not None
        assert best_ask is not None
        assert (best_bid.price, best_ask.price) == (102, 100)
        assert [lvl.price for lvl in bids.levels()] == [102, 101, 100]
        assert [lvl.price for lvl in asks.levels()] == [100, 101, 102]
        assert len(bids) == 3

    def test_removing_non_best_level(self) -> None:
        bids = BookSide(Side.BUY)
        orders = [order(i, price=p) for i, p in enumerate((100, 101, 102), start=1)]
        for o in orders:
            bids.add(o)
        bids.remove(orders[1])
        assert [lvl.price for lvl in bids.levels()] == [102, 100]

    def test_remove_non_resting_raises(self) -> None:
        with pytest.raises(ValueError, match="not resting"):
            BookSide(Side.BUY).remove(order(1))


class TestOrderBook:
    def test_duplicate_id_raises(self) -> None:
        book = OrderBook()
        book.add(order(1))
        with pytest.raises(ValueError, match="duplicate"):
            book.add(order(1))

    def test_contains_and_reduce_non_resting(self) -> None:
        book = OrderBook()
        o = order(1)
        book.add(o)
        assert 1 in book
        assert 2 not in book
        book.remove(o)
        with pytest.raises(ValueError, match="not resting"):
            book.reduce(o, 1)


def test_failed_add_leaves_no_empty_level() -> None:
    """Regression (third review): add() registered a level before appending could fail."""
    side = BookSide(Side.BUY)
    o = order(1, price=100)
    PriceLevel(100).append(o)  # o now belongs to a level outside the book
    with pytest.raises(ValueError, match="already"):
        side.add(o)
    assert len(side) == 0
    assert side.best() is None


def test_remove_tail_then_append() -> None:
    """Regression (fourth review): a lost tail pointer would orphan older orders."""
    level = PriceLevel(100)
    a, b, c = order(1), order(2), order(3)
    level.append(a)
    level.append(b)
    level.remove(b)
    assert level.tail is a
    level.append(c)
    assert [o.order_id for o in level] == [1, 3]
    assert level.head is a
    assert level.tail is c
    assert a.next is c
    assert c.prev is a
