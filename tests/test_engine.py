"""Example-based tests for the matching engine. One rule per test."""

from collections.abc import Sequence

import pytest

from exsim.engine import (
    BookDepth,
    CancelReason,
    Fill,
    MatchingEngine,
    OrderAccepted,
    OrderCancelled,
    OrderRejected,
    OrderRested,
    OrderType,
    RejectReason,
    Side,
    TopOfBook,
)

BUY, SELL = Side.BUY, Side.SELL


def fills(events: Sequence[object]) -> list[Fill]:
    return [e for e in events if isinstance(e, Fill)]


@pytest.fixture
def engine() -> MatchingEngine:
    return MatchingEngine()


class TestResting:
    def test_limit_order_on_empty_book_rests(self, engine: MatchingEngine) -> None:
        events = engine.submit_limit("a", BUY, 100, 5)
        assert events == [
            OrderAccepted(1, "a", BUY, OrderType.LIMIT, 100, 5),
            OrderRested(1, "a", BUY, 100, 5),
        ]
        assert engine.top_of_book() == TopOfBook(100, 5, None, 0)
        assert len(engine) == 1

    def test_non_crossing_orders_both_rest(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 99, 5)
        events = engine.submit_limit("b", SELL, 101, 7)
        assert not fills(events)
        assert engine.top_of_book() == TopOfBook(99, 5, 101, 7)

    def test_same_price_quantities_aggregate(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 5)
        engine.submit_limit("b", BUY, 100, 3)
        assert engine.top_of_book().bid_quantity == 8

    def test_best_bid_is_highest_and_best_ask_is_lowest(self, engine: MatchingEngine) -> None:
        for p in (98, 100, 99):
            engine.submit_limit("a", BUY, p, 1)
        for p in (103, 101, 102):
            engine.submit_limit("b", SELL, p, 1)
        assert engine.best_bid() == 100
        assert engine.best_ask() == 101

    def test_order_ids_are_sequential_including_rejects(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 1)
        engine.submit_limit("a", BUY, 100, 0)
        events = engine.submit_market("a", SELL, 1)
        assert events[0] == OrderAccepted(3, "a", SELL, OrderType.MARKET, None, 1)


class TestMatching:
    def test_full_fill_at_maker_price(self, engine: MatchingEngine) -> None:
        engine.submit_limit("maker", SELL, 100, 5)
        events = engine.submit_limit("taker", BUY, 105, 5)
        assert fills(events) == [Fill(2, 1, "taker", "maker", BUY, 100, 5, 0, 0)]
        assert not any(isinstance(e, OrderRested) for e in events)
        assert len(engine) == 0

    def test_partial_fill_of_resting_order_keeps_remainder(self, engine: MatchingEngine) -> None:
        engine.submit_limit("maker", SELL, 100, 10)
        engine.submit_limit("taker", BUY, 100, 4)
        view = engine.get_order(1)
        assert view is not None
        assert view.remaining == 6
        assert view.quantity == 10
        assert view.side is SELL
        assert engine.top_of_book() == TopOfBook(None, 0, 100, 6)

    def test_partial_fill_of_incoming_rests_remainder(self, engine: MatchingEngine) -> None:
        engine.submit_limit("maker", SELL, 100, 4)
        events = engine.submit_limit("taker", BUY, 100, 10)
        assert events[-1] == OrderRested(2, "taker", BUY, 100, 6)
        assert engine.top_of_book() == TopOfBook(100, 6, None, 0)

    def test_sweeps_multiple_levels_best_price_first(self, engine: MatchingEngine) -> None:
        engine.submit_limit("m1", SELL, 102, 5)
        engine.submit_limit("m2", SELL, 100, 5)
        engine.submit_limit("m3", SELL, 101, 5)
        events = engine.submit_limit("t", BUY, 101, 12)
        assert [(f.price, f.quantity) for f in fills(events)] == [(100, 5), (101, 5)]
        assert events[-1] == OrderRested(4, "t", BUY, 101, 2)
        assert engine.top_of_book() == TopOfBook(101, 2, 102, 5)

    def test_limit_price_is_respected(self, engine: MatchingEngine) -> None:
        engine.submit_limit("m", SELL, 101, 5)
        events = engine.submit_limit("t", BUY, 100, 5)
        assert not fills(events)
        assert engine.top_of_book() == TopOfBook(100, 5, 101, 5)

    def test_sell_taker_hits_highest_bid_first(self, engine: MatchingEngine) -> None:
        engine.submit_limit("m1", BUY, 99, 5)
        engine.submit_limit("m2", BUY, 100, 5)
        events = engine.submit_limit("t", SELL, 98, 7)
        assert [(f.maker_owner, f.price, f.quantity) for f in fills(events)] == [
            ("m2", 100, 5),
            ("m1", 99, 2),
        ]

    def test_time_priority_within_level(self, engine: MatchingEngine) -> None:
        engine.submit_limit("first", SELL, 100, 3)
        engine.submit_limit("second", SELL, 100, 3)
        engine.submit_limit("third", SELL, 100, 3)
        events = engine.submit_limit("t", BUY, 100, 5)
        assert [(f.maker_owner, f.quantity) for f in fills(events)] == [
            ("first", 3),
            ("second", 2),
        ]

    def test_partial_fill_does_not_lose_time_priority(self, engine: MatchingEngine) -> None:
        engine.submit_limit("first", SELL, 100, 5)
        engine.submit_limit("second", SELL, 100, 5)
        engine.submit_limit("t1", BUY, 100, 2)
        events = engine.submit_limit("t2", BUY, 100, 4)
        assert [(f.maker_owner, f.quantity) for f in fills(events)] == [
            ("first", 3),
            ("second", 1),
        ]

    def test_fill_buyer_and_seller(self, engine: MatchingEngine) -> None:
        engine.submit_limit("s", SELL, 100, 1)
        (fill,) = fills(engine.submit_limit("b", BUY, 100, 1))
        assert (fill.buyer, fill.seller) == ("b", "s")
        engine.submit_limit("b2", BUY, 100, 1)
        (fill,) = fills(engine.submit_limit("s2", SELL, 100, 1))
        assert (fill.buyer, fill.seller) == ("b2", "s2")


class TestMarketOrders:
    def test_market_order_fills_and_never_rests(self, engine: MatchingEngine) -> None:
        engine.submit_limit("m", SELL, 100, 3)
        engine.submit_limit("m", SELL, 105, 3)
        events = engine.submit_market("t", BUY, 10)
        assert [(f.price, f.quantity) for f in fills(events)] == [(100, 3), (105, 3)]
        assert events[-1] == OrderCancelled(3, "t", BUY, 4, CancelReason.UNFILLED)
        assert len(engine) == 0

    def test_market_order_on_empty_book_is_cancelled(self, engine: MatchingEngine) -> None:
        events = engine.submit_market("t", SELL, 5)
        assert events == [
            OrderAccepted(1, "t", SELL, OrderType.MARKET, None, 5),
            OrderCancelled(1, "t", SELL, 5, CancelReason.UNFILLED),
        ]

    def test_exactly_filled_market_order_has_no_cancel(self, engine: MatchingEngine) -> None:
        engine.submit_limit("m", BUY, 100, 5)
        events = engine.submit_market("t", SELL, 5)
        assert not any(isinstance(e, OrderCancelled) for e in events)


class TestCancel:
    def test_cancel_removes_order(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 5)
        assert engine.cancel(1, "a") == [OrderCancelled(1, "a", BUY, 5, CancelReason.USER)]
        assert len(engine) == 0
        assert engine.top_of_book() == TopOfBook(None, 0, None, 0)

    def test_cancel_reports_remaining_after_partial_fill(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 5)
        engine.submit_limit("b", SELL, 100, 2)
        assert engine.cancel(1, "a") == [OrderCancelled(1, "a", BUY, 3, CancelReason.USER)]

    def test_cancel_middle_of_queue_preserves_others(self, engine: MatchingEngine) -> None:
        for owner in ("x", "y", "z"):
            engine.submit_limit(owner, SELL, 100, 1)
        engine.cancel(2, "y")
        events = engine.submit_limit("t", BUY, 100, 2)
        assert [f.maker_owner for f in fills(events)] == ["x", "z"]

    def test_cancel_unknown_order_rejected(self, engine: MatchingEngine) -> None:
        assert engine.cancel(42, "a") == [OrderRejected(42, "a", RejectReason.UNKNOWN_ORDER)]

    def test_cancel_twice_rejected(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 5)
        engine.cancel(1, "a")
        assert engine.cancel(1, "a") == [OrderRejected(1, "a", RejectReason.UNKNOWN_ORDER)]

    def test_cancel_filled_order_rejected(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 5)
        engine.submit_limit("b", SELL, 100, 5)
        assert engine.cancel(1, "a") == [OrderRejected(1, "a", RejectReason.UNKNOWN_ORDER)]

    def test_cancel_by_non_owner_rejected(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 5)
        assert engine.cancel(1, "b") == [OrderRejected(1, "b", RejectReason.NOT_OWNER)]
        assert len(engine) == 1

    def test_cancel_last_order_at_level_removes_level(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 5)
        engine.submit_limit("a", BUY, 99, 5)
        engine.cancel(1, "a")
        assert engine.best_bid() == 99
        assert engine.depth(5) == BookDepth(bids=((99, 5),), asks=())

    def test_cancel_all(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 99, 1)
        engine.submit_limit("b", BUY, 99, 1)
        engine.submit_limit("a", SELL, 101, 2)
        events = engine.cancel_all("a")
        assert [e.order_id for e in events if isinstance(e, OrderCancelled)] == [1, 3]
        assert [o.owner for o in engine.resting_orders(BUY)] == ["b"]
        assert engine.cancel_all("nobody") == []


class TestValidation:
    @pytest.mark.parametrize("qty", [0, -1])
    def test_bad_quantity_rejected(self, engine: MatchingEngine, qty: int) -> None:
        assert engine.submit_limit("a", BUY, 100, qty) == [
            OrderRejected(1, "a", RejectReason.INVALID_QUANTITY)
        ]
        assert engine.submit_market("a", BUY, qty) == [
            OrderRejected(2, "a", RejectReason.INVALID_QUANTITY)
        ]
        assert len(engine) == 0

    @pytest.mark.parametrize("price", [0, -5])
    def test_bad_price_rejected(self, engine: MatchingEngine, price: int) -> None:
        assert engine.submit_limit("a", BUY, price, 1) == [
            OrderRejected(1, "a", RejectReason.INVALID_PRICE)
        ]

    def test_negative_depth_rejected(self, engine: MatchingEngine) -> None:
        with pytest.raises(ValueError, match="non-negative"):
            engine.depth(-1)


class TestSelfTradePrevention:
    def test_incoming_cancelled_resting_kept(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", SELL, 100, 5)
        events = engine.submit_limit("a", BUY, 100, 5)
        assert events[-1] == OrderCancelled(2, "a", BUY, 5, CancelReason.SELF_TRADE)
        assert not fills(events)
        assert engine.top_of_book() == TopOfBook(None, 0, 100, 5)

    def test_fills_others_ahead_then_stops(self, engine: MatchingEngine) -> None:
        engine.submit_limit("other", SELL, 100, 2)
        engine.submit_limit("a", SELL, 100, 2)
        engine.submit_limit("other", SELL, 100, 2)
        events = engine.submit_limit("a", BUY, 101, 10)
        assert [(f.maker_owner, f.quantity) for f in fills(events)] == [("other", 2)]
        assert events[-1] == OrderCancelled(4, "a", BUY, 8, CancelReason.SELF_TRADE)
        assert engine.top_of_book() == TopOfBook(None, 0, 100, 4)

    def test_market_order_self_trade(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 5)
        events = engine.submit_market("a", SELL, 3)
        assert events[-1] == OrderCancelled(2, "a", SELL, 3, CancelReason.SELF_TRADE)
        assert sum(isinstance(e, OrderCancelled) for e in events) == 1

    def test_own_order_behind_limit_price_does_not_trigger(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", SELL, 102, 5)
        engine.submit_limit("b", SELL, 100, 5)
        events = engine.submit_limit("a", BUY, 101, 8)
        assert [f.quantity for f in fills(events)] == [5]
        assert events[-1] == OrderRested(3, "a", BUY, 101, 3)


class TestQueries:
    def test_depth_aggregates_and_orders_levels(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 99, 1)
        engine.submit_limit("b", BUY, 99, 2)
        engine.submit_limit("a", BUY, 100, 4)
        engine.submit_limit("a", BUY, 97, 1)
        engine.submit_limit("c", SELL, 103, 1)
        engine.submit_limit("c", SELL, 102, 6)
        assert engine.depth(2) == BookDepth(bids=((100, 4), (99, 3)), asks=((102, 6), (103, 1)))
        assert engine.depth(0) == BookDepth(bids=(), asks=())

    def test_get_order_unknown_returns_none(self, engine: MatchingEngine) -> None:
        assert engine.get_order(1) is None

    def test_orders_of_and_open_quantity(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 99, 3)
        engine.submit_limit("a", SELL, 105, 2)
        engine.submit_limit("a", BUY, 98, 4)
        assert [o.order_id for o in engine.orders_of("a")] == [1, 2, 3]
        assert engine.open_quantity("a", BUY) == 7
        assert engine.open_quantity("a", SELL) == 2
        engine.submit_limit("b", SELL, 99, 1)
        assert engine.open_quantity("a", BUY) == 6
        engine.cancel(1, "a")
        assert engine.open_quantity("a", BUY) == 4
        assert engine.open_quantity("nobody", BUY) == 0

    def test_resting_orders_in_priority_order(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", SELL, 101, 1)
        engine.submit_limit("b", SELL, 100, 1)
        engine.submit_limit("c", SELL, 101, 1)
        assert [o.owner for o in engine.resting_orders(SELL)] == ["b", "a", "c"]

    def test_deterministic_replay(self) -> None:
        def run() -> list[object]:
            e = MatchingEngine()
            out: list[object] = []
            out += e.submit_limit("a", BUY, 100, 5)
            out += e.submit_limit("b", SELL, 99, 3)
            out += e.submit_market("c", SELL, 4)
            out += e.cancel(1, "a")
            return out

        assert run() == run()


class TestTypeChecks:
    """Regression: wrong types used to corrupt the book (review of milestone 1)."""

    def test_plain_string_side_rejected(self, engine: MatchingEngine) -> None:
        with pytest.raises(TypeError, match="side"):
            engine.submit_limit("a", "buy", 100, 5)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="side"):
            engine.submit_market("a", "sell", 5)  # type: ignore[arg-type]
        assert len(engine) == 0

    @pytest.mark.parametrize(
        ("price", "qty"),
        [(100.5, 1), (100, 0.5), (True, 1), (100, True), (float("nan"), 1), ("100", 1)],
    )
    def test_non_int_price_or_quantity_rejected(
        self, engine: MatchingEngine, price: object, qty: object
    ) -> None:
        with pytest.raises(TypeError):
            engine.submit_limit("a", BUY, price, qty)  # type: ignore[arg-type]
        assert len(engine) == 0

    def test_type_error_does_not_consume_an_order_id(self, engine: MatchingEngine) -> None:
        with pytest.raises(TypeError):
            engine.submit_market("a", BUY, 1.0)  # type: ignore[arg-type]
        assert engine.submit_limit("a", BUY, 100, 1)[0] == OrderAccepted(
            1, "a", BUY, OrderType.LIMIT, 100, 1
        )


class TestMoreEdgeCases:
    def test_quantity_reports_original_after_partial_fill_on_entry(
        self, engine: MatchingEngine
    ) -> None:
        """Regression: a surviving mutation stored the leftover as the order's quantity."""
        engine.submit_limit("m", SELL, 100, 3)
        engine.submit_limit("t", BUY, 100, 10)
        view = engine.get_order(2)
        assert view is not None
        assert (view.quantity, view.remaining, view.side) == (10, 7, BUY)

    def test_cancel_market_order_id_is_unknown(self, engine: MatchingEngine) -> None:
        engine.submit_limit("m", SELL, 100, 1)
        engine.submit_market("t", BUY, 5)
        assert engine.cancel(2, "t") == [OrderRejected(2, "t", RejectReason.UNKNOWN_ORDER)]

    def test_cancel_rejected_order_id_is_unknown(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 0)
        assert engine.cancel(1, "a") == [OrderRejected(1, "a", RejectReason.UNKNOWN_ORDER)]

    def test_market_fills_others_then_self_trade_no_unfilled(self, engine: MatchingEngine) -> None:
        engine.submit_limit("other", BUY, 101, 2)
        engine.submit_limit("a", BUY, 100, 2)
        events = engine.submit_market("a", SELL, 10)
        assert [(f.maker_owner, f.price, f.quantity) for f in fills(events)] == [("other", 101, 2)]
        cancels = [e for e in events if isinstance(e, OrderCancelled)]
        assert cancels == [OrderCancelled(3, "a", SELL, 8, CancelReason.SELF_TRADE)]
        assert engine.top_of_book() == TopOfBook(100, 2, None, 0)

    def test_sell_self_trade_across_levels(self, engine: MatchingEngine) -> None:
        engine.submit_limit("x", BUY, 103, 1)
        engine.submit_limit("y", BUY, 102, 1)
        engine.submit_limit("a", BUY, 101, 5)
        engine.submit_limit("z", BUY, 100, 5)
        events = engine.submit_limit("a", SELL, 99, 10)
        assert [(f.maker_owner, f.price) for f in fills(events)] == [("x", 103), ("y", 102)]
        assert events[-1] == OrderCancelled(5, "a", SELL, 8, CancelReason.SELF_TRADE)
        assert engine.best_bid() == 101
        assert engine.best_ask() is None


class TestSpecChoices:
    """Hand-written expectations for choices the reference model shares with the engine."""

    def test_quantity_checked_before_price(self, engine: MatchingEngine) -> None:
        assert engine.submit_limit("a", BUY, 0, 0) == [
            OrderRejected(1, "a", RejectReason.INVALID_QUANTITY)
        ]
        assert engine.submit_limit("a", BUY, -1, -1) == [
            OrderRejected(2, "a", RejectReason.INVALID_QUANTITY)
        ]

    def test_sequence_assigned_only_when_resting(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 90, 1)  # rests: sequence 1
        engine.submit_limit("a", BUY, 90, 0)  # rejected
        engine.submit_market("b", BUY, 1)  # never rests
        engine.submit_limit("c", SELL, 200, 1)  # rests: sequence 2
        engine.submit_limit("c", BUY, 300, 1)  # self-trade cancelled, never rests
        engine.submit_limit("d", BUY, 91, 1)  # rests: sequence 3
        assert [(o.order_id, o.sequence) for o in engine.resting_orders(BUY)] == [(6, 3), (1, 1)]
        assert [(o.order_id, o.sequence) for o in engine.resting_orders(SELL)] == [(4, 2)]

    def test_stp_not_triggered_when_quantity_runs_out_first(self, engine: MatchingEngine) -> None:
        engine.submit_limit("other", SELL, 100, 2)
        engine.submit_limit("a", SELL, 100, 2)
        events = engine.submit_limit("a", BUY, 100, 2)
        assert [(f.maker_owner, f.quantity) for f in fills(events)] == [("other", 2)]
        assert not any(isinstance(e, OrderCancelled) for e in events)

    def test_depth_larger_than_book(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 99, 1)
        assert engine.depth(10) == BookDepth(bids=((99, 1),), asks=())

    def test_side_opposite(self) -> None:
        assert (BUY.opposite, SELL.opposite) == (SELL, BUY)


class TestMoreTypeChecks:
    """Regression (second review): a non-str owner corrupted the book mid-match."""

    def test_bad_owner_rejected_before_matching(self, engine: MatchingEngine) -> None:
        engine.submit_limit("m", SELL, 100, 2)
        for bad in (["x"], None, 5):
            with pytest.raises(TypeError, match="owner"):
                engine.submit_limit(bad, BUY, 100, 5)  # type: ignore[arg-type]
            with pytest.raises(TypeError, match="owner"):
                engine.submit_market(bad, BUY, 5)  # type: ignore[arg-type]
        assert engine.top_of_book() == TopOfBook(None, 0, 100, 2)
        assert engine.submit_limit("z", SELL, 100, 1)[0] == OrderAccepted(
            2, "z", SELL, OrderType.LIMIT, 100, 1
        )

    @pytest.mark.parametrize(("order_id", "owner"), [(True, "a"), (1.0, "a"), (1, None)])
    def test_cancel_types(self, engine: MatchingEngine, order_id: object, owner: object) -> None:
        engine.submit_limit("a", BUY, 100, 1)
        with pytest.raises(TypeError):
            engine.cancel(order_id, owner)  # type: ignore[arg-type]
        assert len(engine) == 1

    def test_depth_type(self, engine: MatchingEngine) -> None:
        with pytest.raises(TypeError):
            engine.depth(2.5)  # type: ignore[arg-type]


class TestQueryTypeChecks:
    """Regression (third review): queries accepted raw strings and returned the wrong side."""

    def test_query_argument_types(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", BUY, 100, 1)
        with pytest.raises(TypeError):
            engine.resting_orders("buy")  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            engine.open_quantity("a", "buy")  # type: ignore[arg-type]
        with pytest.raises(TypeError):
            engine.get_order(True)
        with pytest.raises(TypeError):
            engine.orders_of(None)  # type: ignore[arg-type]


class TestCancelPaths:
    def test_cancel_tail_then_add_keeps_queue(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", SELL, 100, 1)
        engine.submit_limit("b", SELL, 100, 1)
        assert engine.cancel(2, "b") == [OrderCancelled(2, "b", SELL, 1, CancelReason.USER)]
        engine.submit_limit("c", SELL, 100, 1)
        assert [o.owner for o in engine.resting_orders(SELL)] == ["a", "c"]
        assert engine.top_of_book().ask_quantity == 2

    def test_owner_index_updated_on_cancel_and_fill(self, engine: MatchingEngine) -> None:
        engine.submit_limit("a", SELL, 100, 1)
        engine.submit_limit("a", SELL, 101, 1)
        engine.cancel(1, "a")
        engine.submit_limit("b", BUY, 101, 1)  # fills order 2
        assert engine.orders_of("a") == []
        assert engine.cancel_all("a") == []

    def test_cancel_all_and_open_quantity_type_checks(self, engine: MatchingEngine) -> None:
        with pytest.raises(TypeError):
            engine.cancel_all(None)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="owner"):
            engine.open_quantity(5, BUY)  # type: ignore[arg-type]
