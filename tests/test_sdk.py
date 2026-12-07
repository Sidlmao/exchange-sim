"""Tests for the bot SDK and the example bots."""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import AsyncIterator
from typing import Any, override

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from exsim.bots import BOTS, MarketMaker, MeanReversion, Momentum, RandomTrader
from exsim.bots.__main__ import load_bot_class, make_bot
from exsim.engine import CancelReason, OrderType, Side
from exsim.protocol.messages import (
    Ack,
    BookUpdate,
    Cancel,
    CancelAll,
    Cancelled,
    Error,
    FillReport,
    NewOrder,
    Reject,
    RejectCode,
    SessionState,
    Trade,
    Welcome,
)
from exsim.sdk import Bot, ConnectionRejectedError, ExchangeClient
from exsim.sdk.bot import CONNECT_RETRIES
from exsim.server.exchange import Exchange, ExchangeConfig
from exsim.server.server import ExchangeServer, ServerConfig

BUY, SELL = Side.BUY, Side.SELL


class FakeClient:
    """Records what a bot sends, so strategies can be tested without a network."""

    def __init__(self) -> None:
        self.orders: list[tuple[int, Side, int, int | None]] = []
        self.cancels: list[int] = []
        self.cancel_alls = 0

    def new_order(self, coid: int, side: Side, qty: int, price: int | None = None) -> None:
        self.orders.append((coid, side, qty, price))

    def cancel(self, coid: int) -> None:
        self.cancels.append(coid)

    def cancel_all(self) -> None:
        self.cancel_alls += 1


def attach(
    bot: Bot, *, limit: int = 100, position: int = 0, ref: int = 10_000, band: int | None = None
) -> FakeClient:
    fake = FakeClient()
    bot.bind(fake, Welcome(bot.name, limit, 50, ref, band, None, True, position, 0))
    return fake


def book(bid: int | None, ask: int | None, seq: int = 1) -> BookUpdate:
    return BookUpdate(seq, bid, 0 if bid is None else 5, ask, 0 if ask is None else 5)


# ------------------------------------------------------------------------------------------
# Bot state tracking
# ------------------------------------------------------------------------------------------


class TestBotState:
    def test_book_trade_and_session(self) -> None:
        bot = Bot("b")
        attach(bot)
        bot.handle(BookUpdate(1, 99, 3, 101, 4))
        assert (bot.best_bid, bot.bid_size, bot.best_ask, bot.ask_size) == (99, 3, 101, 4)
        assert bot.mid == 100
        bot.handle(Trade(2, 101, 1, BUY))
        assert bot.last_trade == 101
        bot.handle(SessionState(open=False))
        assert not bot.session_open

    def test_fair_price_fallbacks(self) -> None:
        bot = Bot("b")
        attach(bot, ref=500)
        assert bot.mid is None
        assert bot.fair_price() == 500
        bot.handle(Trade(1, 510, 1, BUY))
        assert bot.fair_price() == 510
        bot.handle(BookUpdate(2, 520, 1, 523, 1))
        assert bot.fair_price() == 521  # floor of 521.5, same as the exchange

    def test_order_lifecycle(self) -> None:
        bot = Bot("b")
        fake = attach(bot)
        coid = bot.buy(5, 99)
        assert fake.orders == [(0, BUY, 5, 99)]
        assert bot.open_orders[coid].remaining == 5
        assert not bot.open_orders[coid].acked
        bot.handle(Ack(coid, 1))
        assert bot.open_orders[coid].acked
        bot.handle(FillReport(coid, 1, BUY, 99, 2, 3, position=2, cash=-198))
        assert (bot.position, bot.cash, bot.open_orders[coid].remaining) == (2, -198, 3)
        bot.handle(FillReport(coid, 1, BUY, 99, 3, 0, position=5, cash=-495))
        assert coid not in bot.open_orders

    def test_cancel_and_cancel_all_update_open_orders_immediately(self) -> None:
        bot = Bot("b")
        fake = attach(bot)
        a, b, c = bot.buy(1, 99), bot.buy(1, 98), bot.sell(1, 101)
        bot.cancel(a)
        assert set(bot.open_orders) == {b, c}
        assert fake.cancels == [a]
        bot.cancel_all()
        assert bot.open_orders == {}
        assert fake.cancel_alls == 1

    def test_fill_for_cancel_pending_order_still_updates_position(self) -> None:
        bot = Bot("b")
        attach(bot)
        coid = bot.buy(2, 99)
        bot.cancel_all()
        bot.handle(FillReport(coid, 1, BUY, 99, 2, 0, position=2, cash=-198))
        assert (bot.position, bot.open_orders) == (2, {})

    def test_mark_follows_exchange_rule(self) -> None:
        bot = Bot("b")
        attach(bot, ref=1_000)
        assert bot.mark() == 1_000
        bot.handle(BookUpdate(1, 1_000, 1, 1_300, 1))
        assert bot.mark() == 1_000  # quotes don't move the mark
        bot.handle(Trade(2, 1_010, 1, BUY))
        assert bot.mark() == 1_010
        assert bot.fair_price() == 1_150  # the heuristic does use quotes

    def test_clamp_to_band(self) -> None:
        bot = Bot("b")
        attach(bot, ref=1_000, band=10)
        assert (bot.clamp_to_band(2_000), bot.clamp_to_band(5), bot.clamp_to_band(1_003)) == (
            1_010,
            990,
            1_003,
        )
        nob = Bot("n")
        attach(nob, ref=1_000)
        assert (nob.clamp_to_band(10**9), nob.clamp_to_band(-5)) == (10**9, 1)

    def test_bind_resets_connection_state(self) -> None:
        """Regression: a reused instance kept orders the server had already cancelled."""
        bot = Bot("b")
        attach(bot)
        bot.buy(5, 99)
        bot.handle(BookUpdate(1, 99, 5, 101, 5))
        bot.handle(Trade(2, 100, 1, BUY))
        attach(bot, position=3)
        assert bot.open_orders == {}
        assert bot.best_bid is None
        assert bot.best_ask is None
        assert bot.last_trade is None
        assert bot.position == 3
        assert bot.room(BUY) == 97
        assert bot.buy(1, 99) == 1  # client order ids keep increasing across connections

    def test_ack_and_error_hooks(self) -> None:
        seen: list[str] = []

        class Hooks(Bot):
            @override
            def on_ack(self, ack: Ack) -> None:
                seen.append("ack")

            @override
            def on_error(self, error: Error) -> None:
                seen.append("error")

        bot = Hooks("h")
        attach(bot)
        bot.handle(Ack(0, 1))
        bot.handle(Error(RejectCode.SLOW_CONSUMER, "x"))
        assert seen == ["ack", "error"]

    def test_cancelled_removes_order(self) -> None:
        bot = Bot("b")
        attach(bot)
        coid = bot.sell(1, 101)
        bot.handle(Cancelled(coid, 1, 1, CancelReason.USER))
        assert bot.open_orders == {}

    def test_reject_of_new_order_removes_it(self) -> None:
        bot = Bot("b")
        attach(bot)
        coid = bot.buy(1, 99)
        bot.handle(Reject(RejectCode.POSITION_LIMIT, "x", coid))
        assert bot.open_orders == {}

    def test_reject_only_affects_its_own_order(self) -> None:
        bot = Bot("b")
        attach(bot)
        live = bot.buy(1, 99)
        bot.handle(Ack(live, 1))
        refused = bot.buy(1, 98)
        bot.handle(Reject(RejectCode.MAX_OPEN_ORDERS, "x", refused))
        assert set(bot.open_orders) == {live}

    def test_market_orders_tracked_until_done(self) -> None:
        bot = Bot("b")
        attach(bot, limit=10)
        coid = bot.buy(4)
        assert bot.room(BUY) == 6
        bot.handle(Ack(coid, 1))
        bot.handle(FillReport(coid, 1, BUY, 100, 1, 3, position=1, cash=-100))
        bot.handle(Cancelled(coid, 1, 3, CancelReason.UNFILLED))
        assert bot.open_orders == {}
        assert bot.room(BUY) == 9

    def test_room_mirrors_exchange_worst_case(self) -> None:
        bot = Bot("b")
        attach(bot, limit=10, position=3)
        assert (bot.room(BUY), bot.room(SELL)) == (7, 13)
        bot.buy(5, 99)
        bot.sell(20, 101)
        assert (bot.room(BUY), bot.room(SELL)) == (2, 0)

    def test_coids_increase(self) -> None:
        bot = Bot("b")
        attach(bot)
        assert [bot.buy(1, 1), bot.sell(1, 2), bot.buy(1)] == [0, 1, 2]

    def test_actions_require_connection(self) -> None:
        with pytest.raises(RuntimeError, match="not connected"):
            Bot("b").buy(1, 1)

    def test_callback_errors_are_logged_not_raised(self, caplog: pytest.LogCaptureFixture) -> None:
        class Broken(Bot):
            @override
            def on_trade(self, trade: Trade) -> None:
                raise ValueError("boom")

        bot = Broken("x")
        attach(bot)
        with caplog.at_level(logging.ERROR):
            bot.handle(Trade(1, 100, 1, BUY))
        assert "error in on_trade" in caplog.text
        assert bot.last_trade == 100  # state still updated

    def test_error_message_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        bot = Bot("x")
        with caplog.at_level(logging.ERROR):
            bot.handle(Error(RejectCode.SLOW_CONSUMER, "queue full"))
        assert "slow_consumer" in caplog.text


# ------------------------------------------------------------------------------------------
# Example strategies, tested deterministically through FakeClient
# ------------------------------------------------------------------------------------------


class TestMarketMaker:
    def test_quotes_both_sides_around_last_trade(self) -> None:
        mm = MarketMaker("mm")
        fake = attach(mm)
        mm.handle(Trade(1, 100, 1, BUY))
        mm.on_timer()
        assert fake.cancel_alls == 1
        assert [(s, q, p) for _, s, q, p in fake.orders] == [(BUY, 5, 98), (SELL, 5, 102)]

    def test_uses_reference_before_any_trade(self) -> None:
        mm = MarketMaker("mm")
        fake = attach(mm, ref=500)
        mm.on_timer()
        assert [p for *_, p in fake.orders] == [498, 502]

    def test_no_requote_when_unchanged(self) -> None:
        mm = MarketMaker("mm")
        fake = attach(mm)
        mm.handle(Trade(1, 100, 1, BUY))
        mm.on_timer()
        mm.on_timer()
        assert len(fake.orders) == 2

    def test_inventory_skews_quotes_down_when_long(self) -> None:
        mm = MarketMaker("mm")
        fake = attach(mm, position=50)
        mm.handle(Trade(1, 100, 1, BUY))
        mm.on_timer()
        # center 100, skew 0.1 * 50 = 5 ticks down: quotes 93 / 97
        assert [p for *_, p in fake.orders] == [93, 97]

    def test_own_quotes_in_book_do_not_make_it_drift(self) -> None:
        """Regression: anchoring on its own mid made the skew compound every requote."""
        mm = MarketMaker("mm")
        fake = attach(mm, position=20)
        mm.handle(Trade(1, 10_000, 1, BUY))
        quotes = []
        for seq in range(2, 12):
            mm.quoted = None  # force a requote every tick
            mm.on_timer()
            bid, ask = fake.orders[-2][3], fake.orders[-1][3]
            assert bid is not None
            assert ask is not None
            quotes.append((bid, ask))
            mm.handle(BookUpdate(seq, bid, 5, ask, 5))  # the book is just its own quotes
        assert set(quotes) == {(9996, 10000)}

    def test_respects_position_limit(self) -> None:
        mm = MarketMaker("mm")
        fake = attach(mm, limit=10, position=8)
        mm.on_timer()
        assert [(s, q) for _, s, q, _ in fake.orders] == [(BUY, 2), (SELL, 5)]

    def test_fill_sends_nothing_and_next_tick_requotes_with_skew(self) -> None:
        mm = MarketMaker("mm")
        fake = attach(mm)
        mm.on_timer()
        mm.handle(FillReport(0, 1, BUY, 9_998, 5, 0, position=5, cash=-49_990))
        assert (fake.cancel_alls, len(fake.orders)) == (1, 2)  # nothing sent from on_fill
        mm.on_timer()
        # The fill set the mark to 9,998; skew 0.1 * 5 = 0.5 -> center round(9997.5) = 9998.
        assert fake.cancel_alls == 2
        assert [p for *_, p in fake.orders[-2:]] == [9_996, 10_000]

    def test_quotes_clamped_to_price_band(self) -> None:
        mm = MarketMaker("mm")
        fake = attach(mm, ref=10_000, band=3, position=-50)  # center 10,005 is outside
        mm.on_timer()
        # Both quotes clamp to 10,003; a two-sided quote would self-trade, so it only bids
        # (buying reduces its short position).
        assert [(s, p) for _, s, _, p in fake.orders] == [(BUY, 10_003)]


class TestMomentum:
    def feed(self, bot: Momentum, prices: list[int]) -> None:
        for i, p in enumerate(prices):
            bot.handle(Trade(i, p, 1, BUY))

    def test_waits_for_enough_history(self) -> None:
        bot = Momentum("m")
        fake = attach(bot)
        self.feed(bot, [100] * 19)
        bot.on_timer()
        assert fake.orders == []

    def test_buys_in_uptrend_sells_in_downtrend(self) -> None:
        bot = Momentum("m")
        fake = attach(bot)
        self.feed(bot, [100] * 15 + [110] * 5)
        bot.on_timer()
        assert fake.orders == [(0, BUY, 10, None)]

        down = Momentum("m2")
        fake2 = attach(down)
        self.feed(down, [100] * 15 + [90] * 5)
        down.on_timer()
        assert fake2.orders == [(0, SELL, 10, None)]

    def test_flat_market_flattens_position(self) -> None:
        bot = Momentum("m")
        fake = attach(bot, position=-4)
        self.feed(bot, [100] * 20)
        bot.on_timer()
        assert fake.orders == [(0, BUY, 4, None)]

    def test_waits_while_order_in_flight(self) -> None:
        bot = Momentum("m")
        fake = attach(bot)
        self.feed(bot, [100] * 15 + [110] * 5)
        bot.on_timer()
        bot.on_timer()
        assert len(fake.orders) == 1


class TestMeanReversion:
    def test_sells_above_average_at_the_ask(self) -> None:
        bot = MeanReversion("mr")
        fake = attach(bot)
        bot.handle(Trade(1, 100, 1, BUY))
        bot.handle(book(104, 106))
        bot.handle(Trade(2, 110, 1, BUY))  # ema = 100.5; deviation 9.5 -> target -38
        bot.on_timer()
        assert fake.orders == [(0, SELL, 10, 106)]

    def test_buys_below_average_at_the_bid(self) -> None:
        bot = MeanReversion("mr")
        fake = attach(bot)
        bot.handle(Trade(1, 100, 1, BUY))
        bot.handle(book(94, 96))
        bot.handle(Trade(2, 90, 1, SELL))
        bot.on_timer()
        assert fake.orders == [(0, BUY, 10, 94)]

    def test_nothing_without_trades(self) -> None:
        bot = MeanReversion("mr")
        fake = attach(bot)
        bot.on_timer()
        assert fake.orders == []


class TestRandomTrader:
    def test_deterministic_with_seed(self) -> None:
        def run(seed: int) -> list[tuple[int, Side, int, int | None]]:
            bot = RandomTrader("r", seed=seed)
            fake = attach(bot, limit=8)
            for _ in range(200):
                bot.on_timer()
            return fake.orders

        assert run(1) == run(1)
        assert run(1) != run(2)
        orders = run(3)
        assert orders
        assert any(p is None for *_, p in orders)
        assert any(p is not None for *_, p in orders)

    def test_caps_live_orders(self) -> None:
        bot = RandomTrader("r", seed=7)
        fake = attach(bot, limit=1_000)
        for _ in range(300):
            bot.on_timer()
            limits = [o for o in bot.open_orders.values() if o.price is not None]
            assert len(limits) <= bot.max_live
        assert fake.cancels
        # Regression: market orders (tracked while in flight) must never be cancelled.
        market_ids = {c for c, _, _, p in fake.orders if p is None}
        assert market_ids
        assert not market_ids & set(fake.cancels)


def test_registry_and_loader() -> None:
    assert set(BOTS) == {"random", "market_maker", "momentum", "mean_reversion"}
    assert load_bot_class("momentum") is Momentum
    assert load_bot_class("exsim.bots.market_maker:MarketMaker") is MarketMaker
    with pytest.raises(SystemExit):
        load_bot_class("nope")
    with pytest.raises(SystemExit):
        load_bot_class("exsim.engine:Side")


# ------------------------------------------------------------------------------------------
# Against a live server
# ------------------------------------------------------------------------------------------


@pytest.fixture
async def server() -> AsyncIterator[ExchangeServer]:
    ex = Exchange(ExchangeConfig(position_limit=50))
    srv = ExchangeServer(ex, ServerConfig(port=0))
    await srv.start()
    srv.open_session()
    yield srv
    await srv.stop()


async def wait_for(cond: Any, timeout: float = 3.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not cond():
        assert loop.time() < deadline, "timed out"
        await asyncio.sleep(0.01)


class TestLive:
    async def test_client_connect_and_rejection(self, server: ExchangeServer) -> None:
        c = await ExchangeClient.connect("127.0.0.1", server.port, "alice")
        assert c.welcome.position_limit == 50
        with pytest.raises(ConnectionRejectedError, match="name_in_use"):
            await ExchangeClient.connect("127.0.0.1", server.port, "alice")
        await c.close()

    async def test_bot_round_trip_and_exit_on_server_stop(self, server: ExchangeServer) -> None:
        class OneShot(Bot):
            @override
            def on_start(self) -> None:
                self.buy(3, 9_990)

        bot = OneShot("one")
        task = asyncio.create_task(bot.run(port=server.port))
        await wait_for(lambda: bot.open_orders.get(0) is not None and bot.open_orders[0].acked)
        assert server.exchange.engine.open_quantity("one", BUY) == 3
        await server.stop()
        await asyncio.wait_for(task, 3)

    async def test_all_example_bots_trade_consistently(self, server: ExchangeServer) -> None:
        bots: list[Bot] = [make_bot(cls, name, 42) for name, cls in BOTS.items()]
        for b in bots:
            b.timer_interval = 0.02
            if isinstance(b, Momentum):  # shorter windows so it acts within 2 seconds
                b.fast, b.slow, b.threshold = 2, 6, 0.5
                b.prices = deque(maxlen=b.slow)
        tasks = [asyncio.create_task(b.run(port=server.port)) for b in bots]
        ex = server.exchange
        await wait_for(lambda: len(server.connected_bots) == 4)
        await asyncio.sleep(2.0)
        server.close_session()
        await asyncio.sleep(0.2)

        accounts = ex.accounts.values()
        assert sum(a.trades for a in accounts) > 0
        assert sum(a.position for a in accounts) == 0
        assert sum(a.cash for a in accounts) == 0
        assert sum(s.pnl for s in ex.standings()) == 0
        for b in bots:
            acct = ex.accounts[b.name]
            assert acct.trades > 0, f"{b.name} never traded"
            # Timing races (an order landing just as the session closes, a cancel racing a
            # fill) can legitimately produce session_closed / unknown_order. Risk rejects
            # must never happen: room() and clamp_to_band() exist to prevent them.
            risk = {"position_limit", "invalid_price", "max_open_orders"}
            bad = {r: n for r, n in acct.rejects_by_reason.items() if r in risk}
            assert not bad, f"{b.name} had risk rejects {bad}"
            assert abs(acct.position) <= 50
            assert (b.position, b.cash) == (acct.position, acct.cash)  # SDK view agrees
            assert b.open_orders == {}  # all cancelled at close
            assert b.pending_cancels == {}
        await server.stop()
        await asyncio.wait_for(asyncio.gather(*tasks), 3)


# ------------------------------------------------------------------------------------------
# Regressions and gaps from the milestone 3 review
# ------------------------------------------------------------------------------------------


class Loopback:
    """An OrderSender wired straight into a real Exchange; replies are delivered at once."""

    def __init__(self, exchange: Exchange, bot: Bot) -> None:
        self.ex, self.bot = exchange, bot

    def _deliver(self, outbox: list[tuple[str | None, object]]) -> None:
        for who, msg in outbox:
            if who in (None, self.bot.name):
                self.bot.handle(msg)  # type: ignore[arg-type]

    def new_order(self, coid: int, side: Side, qty: int, price: int | None = None) -> None:
        kind = OrderType.MARKET if price is None else OrderType.LIMIT
        self._deliver(self.ex.handle(self.bot.name, NewOrder(coid, side, kind, qty, price)))  # type: ignore[arg-type]

    def cancel(self, coid: int) -> None:
        self._deliver(self.ex.handle(self.bot.name, Cancel(coid)))  # type: ignore[arg-type]

    def cancel_all(self) -> None:
        self._deliver(self.ex.handle(self.bot.name, CancelAll()))  # type: ignore[arg-type]


@settings(max_examples=150, deadline=None)
@given(
    st.lists(
        st.tuples(
            st.sampled_from(
                ["buy", "sell", "market_buy", "market_sell", "cancel", "cancel_all", "cp"]
            ),
            st.integers(9_990, 10_010),
            st.integers(1, 15),
        ),
        max_size=60,
    )
)
def test_bot_view_matches_real_exchange(actions: list[tuple[str, int, int]]) -> None:
    """Orders sized within room() are never rejected for position_limit, and the SDK's
    position, cash and open orders always equal the exchange's."""
    ex = Exchange(ExchangeConfig(position_limit=20, reference_price=10_000, max_open_orders=500))
    bot = Bot("bot")
    welcome = ex.connect("bot")
    ex.connect("cp")
    ex.open_session()
    loop = Loopback(ex, bot)
    bot.bind(loop, welcome)
    cp_coid = 0
    for action, price, qty in actions:
        if action in ("buy", "sell", "market_buy", "market_sell"):
            side = BUY if action.endswith("buy") else SELL
            size = min(qty, bot.room(side))
            if size:
                bot.place(side, size, None if action.startswith("market") else price)
        elif action == "cancel" and bot.open_orders:
            bot.cancel(next(iter(bot.open_orders)))
        elif action == "cancel_all":
            bot.cancel_all()
        elif action == "cp":
            cp_coid += 1
            side = BUY if price % 2 else SELL
            loop._deliver(ex.handle("cp", NewOrder(cp_coid, side, OrderType.LIMIT, qty, price)))  # type: ignore[arg-type]
        acct = ex.accounts["bot"]
        assert acct.rejects == 0
        assert (bot.position, bot.cash) == (acct.position, acct.cash)
        assert set(bot.open_orders) == set(acct.by_client_id)
        for side in (BUY, SELL):
            assert bot.open_quantity(side) == ex.engine.open_quantity("bot", side)
        assert abs(bot.position) <= 20


class TestLifecycle:
    async def test_abrupt_disconnects_return_cleanly(self) -> None:
        """Regression: run() could raise ConnectionResetError on an abrupt disconnect."""

        class Chatty(Bot):
            timer_interval = 0.001

            @override
            def on_timer(self) -> None:
                self.buy(1, 9_000)
                self.cancel_all()

        ex = Exchange(ExchangeConfig(max_open_orders=10**6, price_band=None))
        srv = ExchangeServer(ex, ServerConfig(port=0))
        await srv.start()
        srv.open_session()
        try:
            for i in range(15):
                bot = Chatty(f"c{i}")
                task = asyncio.create_task(bot.run(port=srv.port))
                await wait_for(lambda name=bot.name: name in srv.connected_bots)
                await asyncio.sleep(0.01)
                srv._abort(srv._by_name[bot.name])
                await asyncio.wait_for(task, 3)  # must not raise
        finally:
            await srv.stop()

    async def test_reconnecting_same_instance_starts_clean(self, server: ExchangeServer) -> None:
        class Once(Bot):
            @override
            def on_start(self) -> None:
                if not self.open_orders:
                    self.buy(10, 9_990)

        bot = Once("again")
        task = asyncio.create_task(bot.run(port=server.port))
        await wait_for(lambda: server.exchange.engine.open_quantity("again", BUY) == 10)
        server._abort(server._by_name["again"])
        await asyncio.wait_for(task, 3)
        assert server.exchange.engine.open_quantity("again", BUY) == 0  # cancelled on disconnect
        task = asyncio.create_task(bot.run(port=server.port))
        await wait_for(lambda: server.exchange.engine.open_quantity("again", BUY) == 10)
        assert list(bot.open_orders) == [1]  # only the new order; the stale one is gone
        assert bot.room(BUY) == 40
        await server.stop()
        await asyncio.wait_for(task, 3)

    async def test_timer_only_runs_while_open_and_survives_errors(self) -> None:
        calls: list[int] = []

        class Ticker(Bot):
            timer_interval = 0.01

            @override
            def on_timer(self) -> None:
                calls.append(1)
                raise RuntimeError("strategy bug")

        srv = ExchangeServer(Exchange(), ServerConfig(port=0))
        await srv.start()
        try:
            bot = Ticker("t")
            task = asyncio.create_task(bot.run(port=srv.port))
            await wait_for(lambda: "t" in srv.connected_bots)
            await asyncio.sleep(0.1)
            assert calls == []  # session closed: no timer callbacks
            srv.open_session()
            await wait_for(lambda: len(calls) >= 3)  # keeps ticking despite the exception
        finally:
            await srv.stop()
        await asyncio.wait_for(task, 3)


def test_mean_reversion_keeps_queue_position() -> None:
    """Regression: it cancelled and re-placed an identical order every tick."""
    bot = MeanReversion("mr")
    fake = attach(bot)
    bot.handle(Trade(1, 100, 1, BUY))
    bot.handle(book(104, 106))
    bot.handle(Trade(2, 110, 1, BUY))
    bot.on_timer()
    bot.on_timer()
    bot.on_timer()
    assert len(fake.orders) == 1
    assert fake.cancel_alls == 0  # nothing to cancel on the first tick, so nothing sent


def test_make_bot_seed_handling() -> None:
    class NoSeed(Bot):
        pass

    class Buggy(Bot):
        def __init__(self, name: str, seed: int | None = None) -> None:
            raise TypeError("bug inside __init__")

    assert isinstance(make_bot(NoSeed, "n", 3), NoSeed)
    rt = make_bot(RandomTrader, "r", 3)
    assert isinstance(rt, RandomTrader)
    with pytest.raises(TypeError, match="bug inside"):
        make_bot(Buggy, "b", 1)


# ------------------------------------------------------------------------------------------
# Regressions from the second milestone 3 review
# ------------------------------------------------------------------------------------------


class DelayedLoopback(Loopback):
    """Like Loopback, but replies queue up and are delivered later, in order."""

    def __init__(self, exchange: Exchange, bot: Bot) -> None:
        super().__init__(exchange, bot)
        self.queue: list[object] = []

    def _deliver(self, outbox: list[tuple[str | None, object]]) -> None:
        self.queue += [m for who, m in outbox if who in (None, self.bot.name)]

    def flush(self, n: int) -> None:
        for _ in range(min(n, len(self.queue))):
            self.bot.handle(self.queue.pop(0))  # type: ignore[arg-type]


@settings(max_examples=300, deadline=None)
# The exact race from the review, pinned so it runs every time: our bid fills (fill still in
# flight), we cancel_all and immediately buy again. Without counting pending cancels,
# room() reports the full limit and the second buy breaches it.
@example(
    actions=[("buy", 10_000, 10), ("cp", 10_000, 10), ("cancel_all", 0, 1), ("buy", 10_000, 15)]
)
@given(
    st.lists(
        st.tuples(
            st.sampled_from(["buy", "sell", "cancel", "cancel_all", "cp", "deliver"]),
            st.integers(9_995, 10_005),
            st.integers(1, 15),
        ),
        max_size=80,
    )
)
def test_room_is_safe_with_replies_in_flight(actions: list[tuple[str, int, int]]) -> None:
    """Regression: after cancel_all(), room() ignored orders whose fills were in flight."""
    ex = Exchange(ExchangeConfig(position_limit=20, reference_price=10_000, max_open_orders=500))
    bot = Bot("bot")
    welcome = ex.connect("bot")
    ex.connect("cp")
    ex.open_session()
    loop = DelayedLoopback(ex, bot)
    bot.bind(loop, welcome)
    cp_coid = 0
    for action, price, qty in actions:
        if action in ("buy", "sell"):
            side = BUY if action == "buy" else SELL
            if size := min(qty, bot.room(side)):
                bot.place(side, size, price)
        elif action == "cancel" and bot.open_orders:
            bot.cancel(next(iter(bot.open_orders)))
        elif action == "cancel_all":
            bot.cancel_all()
        elif action == "cp":
            cp_coid += 1
            side = BUY if price % 2 else SELL
            loop._deliver(ex.handle("cp", NewOrder(cp_coid, side, OrderType.LIMIT, qty, price)))  # type: ignore[arg-type]
        else:
            loop.flush(qty)
        assert ex.accounts["bot"].rejects_by_reason.get("position_limit", 0) == 0
    loop.flush(10**6)
    acct = ex.accounts["bot"]
    assert (bot.position, bot.cash) == (acct.position, acct.cash)
    assert set(bot.open_orders) | set(bot.pending_cancels) == set(acct.by_client_id)
    for side in (BUY, SELL):
        assert bot.open_quantity(side) == ex.engine.open_quantity("bot", side)


def test_pending_cancel_counts_until_confirmed() -> None:
    bot = Bot("b")
    fake = attach(bot, limit=20)
    coid = bot.buy(10, 99)
    bot.handle(Ack(coid, 1))
    bot.cancel_all()
    assert bot.open_orders == {}
    assert bot.room(BUY) == 10  # still counted: it might have filled already
    bot.handle(Cancelled(coid, 1, 10, CancelReason.USER))
    assert bot.room(BUY) == 20
    assert fake.cancel_alls == 1


def test_pending_cancel_resolved_by_fill_then_unknown_order_reject() -> None:
    bot = Bot("b")
    attach(bot, limit=20)
    coid = bot.buy(10, 99)
    bot.handle(Ack(coid, 1))
    bot.cancel(coid)
    bot.handle(FillReport(coid, 1, BUY, 99, 10, 0, position=10, cash=-990))
    assert bot.pending_cancels == {}
    bot.handle(Reject(RejectCode.UNKNOWN_ORDER, "gone", coid))
    assert (bot.position, bot.room(BUY)) == (10, 10)


def test_welcome_seeds_mark_after_reconnect() -> None:
    """Regression: after a reconnect mark() fell back to the reference price."""
    bot = Bot("b")
    bot.bind(FakeClient(), Welcome("b", 100, 50, 10_000, 20, 10_040, True, 0, 0))
    assert bot.mark() == 10_040
    assert bot.clamp_to_band(10_045) == 10_045
    assert bot.clamp_to_band(9_000) == 10_020


async def test_live_welcome_carries_last_trade(server: ExchangeServer) -> None:
    ex = server.exchange
    ex.connect("x")
    ex.connect("y")
    ex.handle("x", NewOrder(1, SELL, OrderType.LIMIT, 1, 10_030))
    ex.handle("y", NewOrder(1, BUY, OrderType.MARKET, 1))
    c = await ExchangeClient.connect("127.0.0.1", server.port, "late")
    assert c.welcome.last_trade == 10_030
    await c.close()


def test_random_trader_never_crosses_itself() -> None:
    """Regression: 10-20% of its orders were cancelled by self-trade prevention."""
    ex = Exchange(ExchangeConfig(position_limit=50, reference_price=10_000, max_open_orders=500))
    bot = RandomTrader("r", seed=11)
    welcome = ex.connect("r")
    ex.open_session()
    bot.bind(Loopback(ex, bot), welcome)
    cancels: list[CancelReason] = []
    original = bot._on_cancelled

    def spy(m: Cancelled) -> None:
        cancels.append(m.reason)
        original(m)

    bot._on_cancelled = spy  # type: ignore[method-assign]
    for _ in range(2_000):
        bot.on_timer()
    assert cancels  # it does cancel (oldest-first and crossing orders)...
    assert CancelReason.SELF_TRADE not in cancels  # ...but never trips STP


def test_random_trader_belief_is_anchored_to_the_mark() -> None:
    bot = RandomTrader("r", seed=5)
    attach(bot, ref=10_000)
    for _ in range(20_000):
        bot.on_timer()
    assert bot.belief is not None
    # An unanchored walk with sd 1.5/tick would be ~200 ticks away after 20k ticks.
    assert abs(bot.belief - 10_000) < 40


@pytest.mark.parametrize(("qty", "price"), [(0, 100), (-1, 100), (1.5, 100), (1, 0), (1, 99.5)])
def test_place_validates_inputs(qty: object, price: object) -> None:
    bot = Bot("b")
    fake = attach(bot)
    with pytest.raises(ValueError, match="must be a positive"):
        bot.place(BUY, qty, price)  # type: ignore[arg-type]
    assert fake.orders == []
    assert bot.open_orders == {}


# ------------------------------------------------------------------------------------------
# Regressions from the third milestone 3 review
# ------------------------------------------------------------------------------------------


def test_market_maker_never_crosses_so_band_holds() -> None:
    """Regression: its bid crossed a resting ask, the trade moved the mark, and its own ask
    then fell outside a narrow price band."""
    ex = Exchange(ExchangeConfig(reference_price=10_000, price_band=5))
    other = ex.connect("other")
    del other
    mm = MarketMaker("mm")
    welcome = ex.connect("mm")
    ex.open_session()
    loop = Loopback(ex, mm)
    mm.bind(loop, welcome)
    loop._deliver(ex.handle("other", NewOrder(1, SELL, OrderType.LIMIT, 1, 9_995)))  # type: ignore[arg-type]
    mm.on_timer()
    assert ex.accounts["mm"].rejects_by_reason == {}
    assert ex.trade_count == 0  # it quoted below the ask instead of hitting it
    # No bid inside the band avoids crossing 9,995, so it skips the bid and only offers.
    assert ex.engine.open_quantity("mm", BUY) == 0
    assert ex.engine.open_quantity("mm", SELL) == 5


def test_reject_of_cancel_pending_order_releases_room() -> None:
    """Regression: an order cancelled before the exchange refused it stayed counted forever."""
    bot = Bot("b")
    attach(bot, limit=20)
    coid = bot.buy(10, 99)
    bot.cancel(coid)  # before any ack
    assert bot.room(BUY) == 10
    bot.handle(Reject(RejectCode.MAX_OPEN_ORDERS, "x", coid))  # the order was never live
    assert bot.pending_cancels == {}
    assert bot.room(BUY) == 20


def test_market_maker_regrows_quote_after_cancels_confirm() -> None:
    """Near the limit, an undersized quote is topped up once cancels confirm, then settles."""
    mm = MarketMaker("mm")
    fake = attach(mm, limit=100, position=93)
    mm.on_timer()
    assert [(s, q) for _, s, q, _ in fake.orders] == [(BUY, 5), (SELL, 5)]  # room(BUY) = 7
    mm.quoted = None
    mm.on_timer()  # forced requote: the old bid is cancel-pending and still counts
    assert [q for _, s, q, _ in fake.orders[-2:] if s is BUY] == [2]
    for coid in list(mm.pending_cancels):
        mm.handle(Cancelled(coid, coid, 5, CancelReason.USER))
    mm.on_timer()  # same prices: top the bid up by 3 (no cancel), back to the full 5
    assert [(s, q) for _, s, q, _ in fake.orders[-1:]] == [(BUY, 3)]
    assert mm.open_quantity(BUY) == 5
    sent = len(fake.orders)
    for _ in range(10):
        mm.on_timer()
    assert len(fake.orders) == sent  # settled: no churn


def test_mean_reversion_sends_nothing_when_idle() -> None:
    bot = MeanReversion("mr")
    fake = attach(bot)
    bot.handle(Trade(1, 100, 1, BUY))  # at its average: target 0, position 0
    for _ in range(10):
        bot.on_timer()
    assert (fake.orders, fake.cancel_alls) == ([], 0)


# ------------------------------------------------------------------------------------------
# Regressions from the fourth milestone 3 review
# ------------------------------------------------------------------------------------------


def test_market_maker_fill_does_not_requote_into_stale_book() -> None:
    """Regression: on_fill requoted from the pre-trade book, re-bid into the aggressor's
    remainder (doubling inventory) and, with a narrow band, got its stale ask rejected."""
    ex = Exchange(ExchangeConfig(reference_price=10_000, price_band=3))
    mm = MarketMaker("mm")
    welcome = ex.connect("mm")
    ex.connect("aggr")
    ex.open_session()
    loop = DelayedLoopback(ex, mm)  # replies arrive later, in order, like the real loop
    mm.bind(loop, welcome)
    mm.on_timer()  # quotes 9998 / 10002 (in band: 10000 +- 3)
    loop.flush(10**6)
    loop._deliver(ex.handle("aggr", NewOrder(1, SELL, OrderType.LIMIT, 20, 9_998)))  # type: ignore[arg-type]
    loop.flush(10**6)  # fill, trade and book updates arrive; on_fill must not requote
    assert ex.accounts["mm"].position == 5
    assert ex.engine.open_quantity("mm", BUY) == 0  # nothing re-bid from on_fill
    mm.on_timer()  # next tick: now with a current book and mark, it doesn't cross
    loop.flush(10**6)
    assert ex.accounts["mm"].position == 5
    assert ex.accounts["mm"].rejects_by_reason == {}


def test_fill_updates_mark_immediately() -> None:
    bot = Bot("b")
    attach(bot)
    coid = bot.buy(1, 10_020)
    bot.handle(FillReport(coid, 1, BUY, 10_020, 1, 0, position=1, cash=-10_020))
    assert bot.mark() == 10_020


def test_market_maker_requotes_after_reconnect() -> None:
    """Regression: an unchanged (mark, position) after a reconnect meant no quotes at all."""
    mm = MarketMaker("mm")
    fake = attach(mm)
    mm.on_start()
    mm.on_timer()
    assert len(fake.orders) == 2
    fake2 = attach(mm)  # reconnect: server cancelled everything
    mm.on_start()
    mm.on_timer()
    assert len(fake2.orders) == 2


def test_market_maker_ask_never_crosses_best_bid() -> None:
    mm = MarketMaker("mm")
    fake = attach(mm)
    mm.handle(BookUpdate(1, 10_003, 5, None, 0))  # someone bids above our would-be ask
    mm.on_timer()
    asks = [p for _, s, _, p in fake.orders if s is SELL]
    assert asks == [10_004]


def test_mean_reversion_replaces_after_working_order_fills() -> None:
    bot = MeanReversion("mr")
    fake = attach(bot)
    bot.handle(Trade(1, 100, 1, BUY))
    bot.handle(book(104, 106))
    bot.handle(Trade(2, 110, 1, BUY))
    bot.on_timer()
    coid = fake.orders[-1][0]
    bot.handle(FillReport(coid, 1, SELL, 106, 10, 0, position=-10, cash=1_060))
    bot.on_timer()  # still wants to be shorter; same price/size as before, but nothing open
    assert len(fake.orders) == 2


async def test_connect_retries_on_server_full_only(monkeypatch: pytest.MonkeyPatch) -> None:
    attempts: list[int] = []
    full = ConnectionRejectedError(Error(RejectCode.SERVER_FULL, "busy"))

    async def flaky(*args: object, **kwargs: object) -> ExchangeClient:
        attempts.append(1)
        raise full

    monkeypatch.setattr(ExchangeClient, "connect", flaky)
    with pytest.raises(ConnectionRejectedError):
        await Bot("b").run(port=1)
    assert len(attempts) == CONNECT_RETRIES  # retried, then gave up

    attempts.clear()
    bad = ConnectionRejectedError(Error(RejectCode.BAD_TOKEN, "no"))

    async def refused(*args: object, **kwargs: object) -> ExchangeClient:
        attempts.append(1)
        raise bad

    monkeypatch.setattr(ExchangeClient, "connect", refused)
    with pytest.raises(ConnectionRejectedError):
        await Bot("b").run(port=1)
    assert len(attempts) == 1  # real errors are not retried


# ------------------------------------------------------------------------------------------
# Regressions from the fifth milestone 3 review
# ------------------------------------------------------------------------------------------


@pytest.mark.parametrize("position", [85, 91, 92, 93, 95, 99, -93])
def test_market_maker_does_not_churn_near_the_limit(position: int) -> None:
    """Regression: near the limit the quote size flipped every tick (5, 2, 5, 2...)."""
    ex = Exchange(ExchangeConfig(reference_price=10_000, position_limit=100))
    ex.connect("mm")
    ex.connect("cp")
    ex.open_session()
    # Give the market maker the starting position by trading with a counterparty.
    side = SELL if position > 0 else BUY
    ex.handle("cp", NewOrder(1, side, OrderType.LIMIT, abs(position), 10_000))
    ex.handle("mm", NewOrder(1, side.opposite, OrderType.MARKET, abs(position)))
    mm = MarketMaker("mm")
    mm.bind(Loopback(ex, mm), Welcome("mm", 100, 50, 10_000, 1_000, 10_000, True, position, 0))
    sent: list[int] = []
    original = mm.place

    def counting_place(side: Side, qty: int, price: int | None = None) -> int:
        sent.append(qty)
        return original(side, qty, price)

    mm.place = counting_place  # type: ignore[method-assign,assignment]
    for _ in range(20):
        mm.on_timer()
    assert len(sent) <= 3, sent  # initial quotes (+ at most one top-up), then quiet
    assert ex.accounts["mm"].rejects == 0


def test_market_maker_requotes_after_session_reopens() -> None:
    """Regression: after close + reopen it never quoted again until something traded."""
    ex = Exchange(ExchangeConfig(reference_price=10_000))
    mm = MarketMaker("mm")
    welcome = ex.connect("mm")
    ex.open_session()
    mm.bind(Loopback(ex, mm), welcome)
    mm.on_timer()
    assert ex.engine.open_quantity("mm", BUY) == 5
    Loopback(ex, mm)._deliver(ex.close_session())  # type: ignore[arg-type]
    Loopback(ex, mm)._deliver(ex.open_session())  # type: ignore[arg-type]
    assert ex.engine.open_quantity("mm", BUY) == 0
    mm.on_timer()
    assert ex.engine.open_quantity("mm", BUY) == 5
    assert ex.engine.open_quantity("mm", SELL) == 5


# ------------------------------------------------------------------------------------------
# From the sixth milestone 3 review
# ------------------------------------------------------------------------------------------


class Joiner(Bot):
    """The example from the Bot docstring, verbatim."""

    @override
    def on_book(self, book: BookUpdate) -> None:
        qty = min(5, self.room(Side.BUY))
        if self.session_open and not self.open_orders and self.best_bid and qty > 0:
            self.buy(qty, self.clamp_to_band(self.best_bid))


def test_docstring_joiner_example_works() -> None:
    import exsim.sdk.bot as bot_module  # noqa: PLC0415

    assert "class Joiner(Bot):" in (bot_module.__doc__ or "")
    ex = Exchange(ExchangeConfig(reference_price=10_000))
    ex.connect("other")
    ex.open_session()
    joiner = Joiner("joiner")
    welcome = ex.connect("joiner")
    loop = Loopback(ex, joiner)
    joiner.bind(loop, welcome)
    loop._deliver(ex.handle("other", NewOrder(1, BUY, OrderType.LIMIT, 3, 9_990)))  # type: ignore[arg-type]
    assert ex.engine.open_quantity("joiner", BUY) == 5
    assert [o.price for o in ex.engine.orders_of("joiner")] == [9_990]


def test_market_maker_not_pinned_by_its_own_old_quote() -> None:
    mm = MarketMaker("mm")
    fake = attach(mm, ref=100)
    mm.on_timer()  # quotes 98 / 102
    mm.handle(BookUpdate(1, 98, 5, 102, 5))  # the book is just our own quotes
    mm.handle(Trade(2, 110, 1, BUY))  # the market moves up 10
    mm.on_timer()
    assert [p for *_, p in fake.orders[-2:]] == [108, 112]  # not pinned to 101 by our ask


def test_market_maker_still_respects_others_at_same_level() -> None:
    mm = MarketMaker("mm")
    fake = attach(mm, ref=100)
    mm.on_timer()  # quotes 98 / 102 (5 each)
    mm.handle(BookUpdate(1, 98, 5, 102, 8))  # 3 more at 102 belong to someone else
    mm.handle(Trade(2, 110, 1, BUY))
    mm.on_timer()
    bid = [p for _, s, _, p in fake.orders[-2:] if s is BUY]
    assert bid == [101]  # must not cross the other participant's ask at 102
