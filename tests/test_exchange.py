"""Tests for the pure exchange layer: auth, risk, id mapping, messages, P&L."""

from collections import defaultdict

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from exsim.engine import CancelReason, OrderType, Side
from exsim.protocol.messages import (
    Ack,
    BookUpdate,
    Cancel,
    CancelAll,
    Cancelled,
    FillReport,
    NewOrder,
    Reject,
    RejectCode,
    ServerMessage,
    SessionState,
    Trade,
)
from exsim.server.exchange import BROADCAST, AuthError, Exchange, ExchangeConfig, Outbox

BUY, SELL = Side.BUY, Side.SELL


def limit(coid: int, side: Side, price: int, qty: int) -> NewOrder:
    return NewOrder(coid, side, OrderType.LIMIT, qty, price)


def market(coid: int, side: Side, qty: int) -> NewOrder:
    return NewOrder(coid, side, OrderType.MARKET, qty)


def to(outbox: Outbox, who: str | None) -> list[ServerMessage]:
    return [m for r, m in outbox if r == who]


@pytest.fixture
def ex() -> Exchange:
    e = Exchange(ExchangeConfig(position_limit=10, max_open_orders=3, reference_price=100))
    e.connect("a")
    e.connect("b")
    e.open_session()
    return e


class TestAuth:
    def test_connect_creates_account_and_welcome(self) -> None:
        e = Exchange()
        w = e.connect("a")
        assert (w.name, w.position, w.cash, w.session_open) == ("a", 0, 0, False)
        assert e.accounts["a"].connected

    def test_name_in_use(self) -> None:
        e = Exchange()
        e.connect("a")
        with pytest.raises(AuthError) as info:
            e.connect("a")
        assert info.value.code is RejectCode.NAME_IN_USE

    def test_reconnect_keeps_position(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, SELL, 100, 2))
        ex.handle("b", limit(1, BUY, 100, 2))
        ex.disconnect("b")
        w = ex.connect("b")
        assert (w.position, w.cash) == (2, -200)

    def test_token_required_when_configured(self) -> None:
        e = Exchange(ExchangeConfig(token="s3cret"))
        for bad in (None, "wrong", ""):
            with pytest.raises(AuthError) as info:
                e.connect("a", bad)
            assert info.value.code is RejectCode.BAD_TOKEN
        assert e.connect("a", "s3cret").name == "a"

    def test_handle_from_disconnected_account_is_a_bug(self, ex: Exchange) -> None:
        ex.disconnect("a")
        with pytest.raises(RuntimeError):
            ex.handle("a", CancelAll())

    def test_disconnect_unknown_or_twice_is_noop(self, ex: Exchange) -> None:
        assert ex.disconnect("nobody") == []
        ex.disconnect("a")
        assert ex.disconnect("a") == []


class TestOrderFlow:
    def test_ack_then_book_update(self, ex: Exchange) -> None:
        out = ex.handle("a", limit(5, BUY, 99, 3))
        assert out == [
            ("a", Ack(5, 1)),
            (BROADCAST, BookUpdate(1, 99, 3, None, 0)),
        ]

    def test_fill_messages_positions_and_trade_print(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, SELL, 101, 5))
        out = ex.handle("b", limit(9, BUY, 102, 3))
        assert to(out, "b") == [
            Ack(9, 2),
            FillReport(9, 2, BUY, 101, 3, 0, position=3, cash=-303),
        ]
        assert to(out, "a") == [FillReport(1, 1, SELL, 101, 3, 2, position=-3, cash=303)]
        assert to(out, BROADCAST) == [Trade(2, 101, 3, BUY), BookUpdate(3, None, 0, 101, 2)]
        assert ex.last_trade_price == 101
        assert ex.recent_trades[0].buyer == "b"

    def test_market_order_unfilled_remainder(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, SELL, 101, 2))
        out = ex.handle("b", market(2, BUY, 5))
        assert to(out, "b")[-1] == Cancelled(2, 2, 3, CancelReason.UNFILLED)

    def test_self_trade_reported(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, SELL, 101, 2))
        out = ex.handle("a", limit(2, BUY, 101, 2))
        assert to(out, "a") == [Ack(2, 2), Cancelled(2, 2, 2, CancelReason.SELF_TRADE)]

    def test_no_book_update_when_top_unchanged(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 100, 1))
        out = ex.handle("a", limit(2, BUY, 99, 1))
        assert to(out, BROADCAST) == []

    def test_seq_shared_and_monotonic(self, ex: Exchange) -> None:
        seqs: list[int] = []
        for out in (
            ex.handle("a", limit(1, SELL, 101, 2)),
            ex.handle("b", limit(1, BUY, 101, 1)),
            ex.handle("b", market(2, BUY, 1)),
        ):
            seqs += [m.seq for m in to(out, BROADCAST) if isinstance(m, BookUpdate | Trade)]
        assert seqs == list(range(1, len(seqs) + 1))
        assert ex.seq == seqs[-1]


class TestClientOrderIds:
    def test_cancel_by_client_id(self, ex: Exchange) -> None:
        ex.handle("a", limit(42, BUY, 99, 3))
        out = ex.handle("a", Cancel(42))
        assert to(out, "a") == [Cancelled(42, 1, 3, CancelReason.USER)]

    def test_duplicate_live_id_rejected(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 99, 1))
        (msg,) = to(ex.handle("a", limit(1, BUY, 98, 1)), "a")
        assert isinstance(msg, Reject)
        assert msg.reason is RejectCode.DUPLICATE_CLIENT_ORDER_ID

    def test_id_reusable_after_order_done(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 99, 1))
        ex.handle("b", limit(1, SELL, 99, 1))  # fills a's order completely
        assert to(ex.handle("a", limit(1, BUY, 98, 1)), "a")[0] == Ack(1, 3)
        ex.handle("a", Cancel(1))
        assert to(ex.handle("a", limit(1, BUY, 97, 1)), "a")[0] == Ack(1, 4)

    def test_ids_are_per_account(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 99, 1))
        assert to(ex.handle("b", limit(1, BUY, 98, 1)), "b")[0] == Ack(1, 2)
        (msg,) = to(ex.handle("b", Cancel(5)), "b")
        assert isinstance(msg, Reject)
        assert msg.reason is RejectCode.UNKNOWN_ORDER

    def test_cannot_cancel_other_accounts_order(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 99, 1))
        ex.handle("b", Cancel(1))
        assert len(ex.engine) == 1

    def test_partially_filled_order_keeps_mapping(self, ex: Exchange) -> None:
        ex.handle("a", limit(7, BUY, 100, 5))
        ex.handle("b", limit(1, SELL, 100, 2))
        assert to(ex.handle("a", Cancel(7)), "a") == [Cancelled(7, 1, 3, CancelReason.USER)]
        assert ex.accounts["a"].by_client_id == {}
        assert ex.accounts["a"].by_order_id == {}

    def test_cancel_all(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 99, 1))
        ex.handle("a", limit(2, SELL, 105, 1))
        out = ex.handle("a", CancelAll())
        assert [m.client_order_id for m in to(out, "a") if isinstance(m, Cancelled)] == [1, 2]


class TestRisk:
    def reason(self, out: Outbox, who: str = "a") -> RejectCode | None:
        msgs = to(out, who)
        return msgs[0].reason if msgs and isinstance(msgs[0], Reject) else None

    def test_order_larger_than_limit(self, ex: Exchange) -> None:
        assert self.reason(ex.handle("a", limit(1, BUY, 99, 11))) is RejectCode.POSITION_LIMIT
        assert self.reason(ex.handle("a", limit(1, BUY, 99, 10))) is None

    def test_resting_orders_count_toward_worst_case(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 99, 6))
        assert self.reason(ex.handle("a", limit(2, BUY, 98, 5))) is RejectCode.POSITION_LIMIT
        assert self.reason(ex.handle("a", limit(3, BUY, 98, 4))) is None
        # Sells are checked against the other side independently.
        assert self.reason(ex.handle("a", limit(4, SELL, 105, 10))) is None

    def test_existing_position_counts(self, ex: Exchange) -> None:
        ex.handle("b", limit(1, SELL, 100, 8))
        ex.handle("a", market(1, BUY, 8))
        assert ex.accounts["a"].position == 8
        assert self.reason(ex.handle("a", market(2, BUY, 3))) is RejectCode.POSITION_LIMIT
        assert self.reason(ex.handle("a", limit(3, SELL, 101, 18))) is None
        assert self.reason(ex.handle("a", limit(4, SELL, 101, 1))) is RejectCode.POSITION_LIMIT

    def test_max_open_orders(self, ex: Exchange) -> None:
        for coid in range(3):
            ex.handle("a", limit(coid, BUY, 90 + coid, 1))
        assert self.reason(ex.handle("a", limit(9, BUY, 80, 1))) is RejectCode.MAX_OPEN_ORDERS
        # Market orders never rest, so they are not counted against the cap.
        ex.handle("b", limit(1, SELL, 120, 1))
        assert self.reason(ex.handle("a", market(10, BUY, 1))) is None

    def test_rejects_are_counted(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 99, 50))
        assert ex.accounts["a"].rejects == 1


class TestSession:
    def test_orders_rejected_while_closed(self) -> None:
        e = Exchange()
        e.connect("a")
        (msg,) = to(e.handle("a", limit(1, BUY, 100, 1)), "a")
        assert isinstance(msg, Reject)
        assert msg.reason is RejectCode.SESSION_CLOSED

    def test_open_close_idempotent_and_broadcast(self, ex: Exchange) -> None:
        assert ex.open_session() == []
        out = ex.close_session()
        assert out[0] == (BROADCAST, SessionState(open=False))
        assert ex.close_session() == []
        assert ex.open_session() == [(BROADCAST, SessionState(open=True))]

    def test_close_cancels_everything_and_freezes_mark(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, SELL, 101, 1))
        ex.handle("b", market(1, BUY, 1))  # trade at 101
        ex.handle("a", limit(2, BUY, 98, 1))
        ex.handle("b", limit(2, SELL, 104, 1))
        out = ex.close_session()
        assert len(ex.engine) == 0
        assert {r for r, m in out if isinstance(m, Cancelled)} == {"a", "b"}
        assert ex.mark_price() == 101  # closing VWAP of the one trade, frozen

    def test_closing_mark_is_vwap_of_recent_trades(self) -> None:
        e = Exchange(ExchangeConfig(reference_price=100, closing_vwap_volume=4))
        for n in ("a", "b"):
            e.connect(n)
        e.open_session()
        for coid, (price, qty) in enumerate([(90, 5), (100, 1), (102, 2), (110, 1)]):
            e.handle("a", limit(coid, SELL, price, qty))
            e.handle("b", market(coid, BUY, qty))
        assert e.mark_price() == 110  # live mark: last trade
        e.close_session()
        # window = last 4 units: 110x1, 102x2, 100x1 -> 414 / 4 = 103.5 -> 103
        assert e.mark_price() == 103

    def test_closing_window_counts_volume_and_weights_partial_trades(self) -> None:
        e = Exchange(ExchangeConfig(reference_price=100, closing_vwap_volume=10))
        for n in ("a", "b"):
            e.connect(n)
        e.open_session()
        e.handle("a", limit(1, SELL, 100, 8))
        e.handle("b", market(1, BUY, 8))
        e.handle("a", limit(2, SELL, 110, 5))
        e.handle("b", market(2, BUY, 5))
        e.close_session()
        # last 10 units: 110x5 and only 5 of the 8 at 100 -> (550 + 500) / 10 = 105
        assert e.mark_price() == 105

    def test_dust_trades_cannot_set_the_closing_mark(self) -> None:
        """Regression (fourth review): 20 one-lot trades used to fill a 20-trade window."""
        e = Exchange(
            ExchangeConfig(reference_price=100, closing_vwap_volume=200, position_limit=1_000)
        )
        for n in ("a", "b"):
            e.connect(n)
        e.open_session()
        e.handle("a", limit(1, SELL, 100, 200))
        e.handle("b", market(1, BUY, 200))
        for coid in range(2, 22):  # 20 one-lot prints at 120
            e.handle("a", limit(coid, SELL, 120, 1))
            e.handle("b", market(coid, BUY, 1))
        assert e.mark_price() == 120
        e.close_session()
        assert e.mark_price() == 102  # (180*100 + 20*120) / 200

    def test_close_with_no_trades_uses_reference(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 98, 1))
        ex.close_session()
        assert ex.mark_price() == 100

    def test_reopened_session_gets_fresh_closing_mark(self, ex: Exchange) -> None:
        """Regression (third review): a second close reused the first close's mark."""
        ex.handle("a", limit(1, SELL, 100, 1))
        ex.handle("b", market(1, BUY, 1))
        ex.close_session()
        assert ex.mark_price() == 100
        ex.open_session()
        ex.handle("a", limit(2, SELL, 105, 1))
        ex.handle("b", market(2, BUY, 1))
        assert ex.mark_price() == 105
        ex.close_session()
        assert ex.mark_price() == 105  # only this session's trades, not the stale 100

    def test_disconnect_cancels_orders_and_returns_only_broadcasts(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, BUY, 98, 1))
        out = ex.disconnect("a")
        assert len(ex.engine) == 0
        assert all(r is BROADCAST for r, _ in out)
        assert to(out, BROADCAST) == [BookUpdate(2, None, 0, None, 0)]


class TestValuation:
    def test_mark_is_last_trade_and_ignores_quotes(self, ex: Exchange) -> None:
        assert ex.mark_price() == 100  # reference
        ex.handle("a", limit(1, SELL, 103, 2))
        ex.handle("b", limit(1, BUY, 101, 1))
        assert ex.mark_price() == 100  # quotes alone never move it
        ex.handle("b", limit(2, BUY, 103, 1))
        assert ex.mark_price() == 103  # last trade

    def test_standings_pnl_and_order(self, ex: Exchange) -> None:
        ex.handle("a", limit(1, SELL, 100, 4))
        ex.handle("b", limit(1, BUY, 100, 4))
        ex.handle("a", limit(2, SELL, 105, 1))
        ex.handle("a", limit(3, BUY, 90, 1))
        ex.handle("b", market(2, BUY, 1))  # last trade 105; a now short 5, b long 5
        ex.handle("a", limit(4, BUY, 105, 1))
        ex.handle("b", market(3, SELL, 1))  # trade at 105 again: back to 4 / -4
        rows = ex.standings()
        assert [r.name for r in rows] == ["b", "a"]
        b, a = rows
        assert (b.position, b.cash, b.mark, b.pnl) == (4, -400, 105, 20)
        assert (a.position, a.cash, a.pnl) == (-4, 400, -20)
        assert sum(r.pnl for r in rows) == 0
        assert (a.trades, a.volume) == (3, 6)


# ------------------------------------------------------------------------------------------
# Property test: random order flow through the exchange
# ------------------------------------------------------------------------------------------

BOTS = ["a", "b", "c"]
LIMIT = 15


class ExchangeMachine(RuleBasedStateMachine):
    """Random flow from three bots, including disconnects and session close/reopen.

    Invariants: no position ever exceeds the limit (pre-trade risk is sufficient), positions
    and cash sum to zero, P&L sums to exactly zero, every message to a bot refers to an id
    it chose, the exchange's id maps agree with the engine's resting orders, market data
    sequence numbers are contiguous, and each order's messages follow the documented
    lifecycle: ack, then fills, then at most one cancelled, and nothing after the end.
    """

    def __init__(self) -> None:
        super().__init__()
        self.ex = Exchange(ExchangeConfig(position_limit=LIMIT, max_open_orders=5))
        for b in BOTS:
            self.ex.connect(b)
        self.ex.open_session()
        self.next_coid: dict[str, int] = defaultdict(int)
        self.sent: dict[str, set[int]] = defaultdict(set)
        self.last_seq = self.ex.seq
        self.last_trade_seen: int | None = None  # from broadcast Trade messages, independently
        # Lifecycle state per engine order id: "live" after ack, "done" after the end.
        self.lifecycle: dict[int, str] = {}

    def _check_outbox(self, out: Outbox) -> None:
        for who, msg in out:
            if who is BROADCAST:
                if isinstance(msg, BookUpdate | Trade):
                    assert msg.seq == self.last_seq + 1, "market data seq gap"
                    self.last_seq = msg.seq
                if isinstance(msg, Trade):
                    self.last_trade_seen = msg.price
                continue
            coid = getattr(msg, "client_order_id", None)
            assert coid is None or coid in self.sent[who]
            if isinstance(msg, Ack):
                assert msg.order_id not in self.lifecycle, "second ack"
                self.lifecycle[msg.order_id] = "live"
            elif isinstance(msg, FillReport):
                assert self.lifecycle.get(msg.order_id) == "live", "fill outside lifecycle"
                if msg.remaining == 0:
                    self.lifecycle[msg.order_id] = "done"
            elif isinstance(msg, Cancelled):
                assert self.lifecycle.get(msg.order_id) == "live", "cancel outside lifecycle"
                self.lifecycle[msg.order_id] = "done"

    def _connected(self, bot: str) -> bool:
        return self.ex.accounts[bot].connected

    @rule(
        bot=st.sampled_from(BOTS),
        side=st.sampled_from([BUY, SELL]),
        price=st.integers(9_995, 10_005),
        qty=st.integers(1, 12),
        is_market=st.booleans(),
    )
    def order(self, bot: str, side: Side, price: int, qty: int, is_market: bool) -> None:
        if not self._connected(bot):
            return
        coid = self.next_coid[bot] % 8  # small id space: exercises reuse and duplicates
        self.next_coid[bot] += 1
        self.sent[bot].add(coid)
        msg = market(coid, side, qty) if is_market else limit(coid, side, price, qty)
        self._check_outbox(self.ex.handle(bot, msg))

    @rule(
        bot=st.sampled_from(BOTS),
        side=st.sampled_from([BUY, SELL]),
        distance=st.integers(1_001, 5_000),
        above=st.booleans(),
    )
    def outside_band(self, bot: str, side: Side, distance: int, above: bool) -> None:
        if not self._connected(bot):
            return
        price = self.ex.mark_price() + (distance if above else -distance)
        coid = 100 + self.next_coid[bot] % 8  # separate id space from the orders above
        self.next_coid[bot] += 1
        self.sent[bot].add(coid)
        out = self.ex.handle(bot, limit(coid, side, max(1, price), 1))
        self._check_outbox(out)
        (msg,) = [m for who, m in out if who == bot]
        assert isinstance(msg, Reject)
        # Earlier checks (session, open-order cap) may legitimately fire first.
        assert msg.reason in (
            RejectCode.INVALID_PRICE,
            RejectCode.SESSION_CLOSED,
            RejectCode.MAX_OPEN_ORDERS,
        )

    @rule(bot=st.sampled_from(BOTS), coid=st.integers(0, 8))
    def cancel(self, bot: str, coid: int) -> None:
        if self._connected(bot):
            self.sent[bot].add(coid)
            self._check_outbox(self.ex.handle(bot, Cancel(coid)))

    @rule(bot=st.sampled_from(BOTS))
    def cancel_all(self, bot: str) -> None:
        if self._connected(bot):
            self._check_outbox(self.ex.handle(bot, CancelAll()))

    @rule(bot=st.sampled_from(BOTS))
    def reconnect(self, bot: str) -> None:
        if self._connected(bot):
            self._check_outbox(self.ex.disconnect(bot))
        else:
            self.ex.connect(bot)

    @precondition(lambda self: self.ex.session_open)
    @rule()
    def close_and_reopen(self) -> None:
        self._check_outbox(self.ex.close_session())
        assert len(self.ex.engine) == 0
        self.ex.open_session()

    @invariant()
    def mark_is_last_trade_or_reference(self) -> None:
        if self.ex.session_open:
            seen = self.last_trade_seen
            expected = seen if seen is not None else self.ex.config.reference_price
            assert self.ex.mark_price() == expected

    @invariant()
    def positions_within_limit(self) -> None:
        for acct in self.ex.accounts.values():
            assert abs(acct.position) <= LIMIT

    @invariant()
    def zero_sum(self) -> None:
        accts = self.ex.accounts.values()
        assert sum(a.position for a in accts) == 0
        assert sum(a.cash for a in accts) == 0
        assert sum(s.pnl for s in self.ex.standings()) == 0

    @invariant()
    def id_maps_match_engine(self) -> None:
        for acct in self.ex.accounts.values():
            resting = {o.order_id for o in self.ex.engine.orders_of(acct.name)}
            assert set(acct.by_order_id) == resting
            assert {v: k for k, v in acct.by_client_id.items()} == acct.by_order_id
            assert len(resting) <= 5
            if not acct.connected:
                assert not resting


ExchangeMachine.TestCase.settings = settings(max_examples=150, stateful_step_count=60)
TestExchangeMachine = ExchangeMachine.TestCase


# ------------------------------------------------------------------------------------------
# Regressions from the second milestone 2 review
# ------------------------------------------------------------------------------------------


class TestMarkManipulation:
    def test_unfillable_far_quote_rejected_by_price_band(self) -> None:
        """Regression: a lone far ask could drag the closing mid (and P&L) anywhere."""
        e = Exchange(ExchangeConfig(reference_price=10_000, price_band=1_000))
        e.connect("x")
        e.open_session()
        (msg,) = to(e.handle("x", limit(1, SELL, 10**9, 1)), "x")
        assert isinstance(msg, Reject)
        assert msg.reason is RejectCode.INVALID_PRICE
        assert to(e.handle("x", limit(2, SELL, 11_000, 1)), "x")[0] == Ack(2, 1)
        (msg,) = to(e.handle("x", limit(3, BUY, 8_999, 1)), "x")
        assert isinstance(msg, Reject)

    def test_leapfrogging_own_quotes_cannot_walk_the_mark(self) -> None:
        """Regression (third review): a bot alternating bid/ask walked a mid-based mark."""
        e = Exchange(ExchangeConfig(reference_price=10_000, max_open_orders=10))
        e.connect("walker")
        e.open_session()
        bid, ask, coid = 9_999, 10_001, 0
        e.handle("walker", limit(coid, BUY, bid, 1))
        e.handle("walker", limit(coid + 1, SELL, ask, 1))
        for _ in range(200):
            coid += 2
            e.handle("walker", limit(coid, BUY, ask - 1, 1))
            e.handle("walker", Cancel(coid - 2))
            bid = ask - 1
            e.handle("walker", limit(coid + 1, SELL, min(bid + 100, 10_000 + 999), 1))
            e.handle("walker", Cancel(coid - 1))
            ask = min(bid + 100, 10_000 + 999)
        assert e.mark_price() == 10_000
        e.close_session()
        assert e.mark_price() == 10_000

    def test_sweep_sets_mark_to_last_fill_and_band_recenters(self) -> None:
        e = Exchange(ExchangeConfig(reference_price=10_000, price_band=1_000))
        for n in ("a", "b"):
            e.connect(n)
        e.open_session()
        for coid, price in enumerate((10_100, 10_500, 10_900)):
            e.handle("a", limit(coid, SELL, price, 1))
        e.handle("b", market(1, BUY, 3))  # sweeps all three levels
        assert e.mark_price() == 10_900  # the last (worst) fill, not the first
        # The band now centres on 10,900: 11,800 is fine, 9,800 is not.
        assert to(e.handle("a", limit(10, SELL, 11_800, 1)), "a")[0] == Ack(10, 5)
        (msg,) = to(e.handle("b", limit(11, BUY, 9_800, 1)), "b")
        assert isinstance(msg, Reject)
        assert msg.reason is RejectCode.INVALID_PRICE

    def test_band_disabled(self) -> None:
        e = Exchange(ExchangeConfig(price_band=None))
        e.connect("x")
        e.open_session()
        assert to(e.handle("x", limit(1, SELL, 10**9, 1)), "x")[0] == Ack(1, 1)


class TestRosterAndLimits:
    def test_roster_requires_listed_name_and_its_own_token(self) -> None:
        e = Exchange(ExchangeConfig(bot_tokens={"a": "ta", "b": "tb"}, token="shared"))
        for name, token in (("a", "tb"), ("a", None), ("c", "ta"), ("a", "shared")):
            with pytest.raises(AuthError) as info:
                e.connect(name, token)
            assert info.value.code is RejectCode.BAD_TOKEN
        assert e.connect("a", "ta").name == "a"
        assert e.connect("b", "tb").name == "b"

    def test_surrogate_token_does_not_raise(self) -> None:
        e = Exchange(ExchangeConfig(token="pw"))
        with pytest.raises(AuthError):
            e.connect("a", "\ud800")

    def test_max_accounts(self) -> None:
        e = Exchange(ExchangeConfig(max_accounts=2))
        e.connect("a")
        e.connect("b")
        with pytest.raises(AuthError) as info:
            e.connect("c")
        assert info.value.code is RejectCode.SERVER_FULL
        e.disconnect("a")
        assert e.connect("a").name == "a"  # existing accounts can still reconnect


def test_peak_position_tracks_real_fills() -> None:
    e = Exchange(ExchangeConfig(reference_price=100, position_limit=10))
    for n in ("a", "b"):
        e.connect(n)
    e.open_session()
    e.handle("a", limit(1, SELL, 100, 8))
    e.handle("b", market(1, BUY, 8))
    e.handle("b", limit(2, SELL, 100, 8))
    e.handle("a", market(2, BUY, 8))  # both back to flat
    assert (e.accounts["a"].position, e.accounts["b"].position) == (0, 0)
    assert (e.accounts["a"].peak_position, e.accounts["b"].peak_position) == (8, 8)
    assert {s.name: s.peak_position for s in e.standings()} == {"a": 8, "b": 8}


@pytest.mark.parametrize(
    "kwargs",
    [
        {"position_limit": 0},
        {"max_open_orders": -1},
        {"reference_price": 0},
        {"closing_vwap_volume": 0},
        {"price_band": 0},
        {"max_accounts": 0},
    ],
)
def test_config_validation(kwargs: dict[str, int]) -> None:
    with pytest.raises(ValueError, match="positive"):
        ExchangeConfig(**kwargs)  # type: ignore[arg-type]


def test_session_without_trades_closes_at_live_mark() -> None:
    e = Exchange(ExchangeConfig(reference_price=100))
    for n in ("a", "b"):
        e.connect(n)
    e.open_session()
    e.handle("a", limit(1, SELL, 150, 1))
    e.handle("b", market(1, BUY, 1))
    e.close_session()
    e.open_session()  # second session: no trades at all
    e.close_session()
    assert e.mark_price() == 150  # the live mark (last trade), not the reference
