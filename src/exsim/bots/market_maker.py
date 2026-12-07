"""Market maker: two-sided quotes around the last trade, skewed against inventory."""

from typing import override

from exsim.sdk import Bot, Side


class MarketMaker(Bot):
    """Quotes ``size`` on each side, ``half_spread`` ticks from a center.

    The center is the last trade price (the reference price before any trade), shifted down
    by ``skew`` ticks per unit of position: a long market maker quotes lower, so it is more
    likely to sell and less likely to buy, and drifts back to flat.

    The anchor is deliberately *not* the mid. The mid is usually the market maker's own
    quotes, so anchoring there makes the skew compound on every requote and walks the
    price away until something fills.

    Quotes are refreshed only on the timer, never inside ``on_fill``: a fill message arrives
    before the trade's book update, so requoting there would use a stale book and could
    cross straight into the aggressor's remaining order. When prices are unchanged, each
    side is topped up to ``size`` with an extra order at the same price instead of being
    cancelled and replaced, so a partly filled quote keeps its queue position.
    """

    timer_interval = 0.2
    half_spread = 2
    size = 5
    skew = 0.1

    def __init__(self, name: str, seed: int | None = None) -> None:
        super().__init__(name)
        self.quoted: tuple[int | None, int | None] | None = None  # prices currently quoted

    @override
    def on_timer(self) -> None:
        center = round(self.mark() - self.skew * self.position)
        bid = self.clamp_to_band(center - self.half_spread)
        ask = self.clamp_to_band(center + self.half_spread)
        # Never cross the book: a crossing quote would trade, move the mark, and could push
        # this bot's other quote out of the price band before the exchange checks it.
        # Only *other* participants' orders count: our own old quotes are about to be
        # replaced, so being pinned by them would just cost an extra requote next tick.
        if self.best_ask is not None and self._others_at(Side.SELL, self.best_ask, self.ask_size):
            bid = min(bid, self.best_ask - 1)
        if self.best_bid is not None and self._others_at(Side.BUY, self.best_bid, self.bid_size):
            ask = max(ask, self.best_bid + 1)
        # If not crossing pushed a quote outside the band, there is no valid price for that
        # side right now: skip it. If the band squeezed both quotes together, a two-sided
        # quote would just self-trade: quote only the side that reduces inventory.
        two_sided = bid < ask
        bid_px = (
            bid if self.clamp_to_band(bid) == bid and (two_sided or self.position < 0) else None
        )
        ask_px = (
            ask if self.clamp_to_band(ask) == ask and (two_sided or self.position > 0) else None
        )

        if (bid_px, ask_px) != self.quoted:
            # Prices moved: replace everything.
            self.cancel_all()
            self.quoted = (bid_px, ask_px)
        # Same prices (or freshly replaced): top each side up to ``size`` with an extra order
        # at the same price, rather than cancel-and-replace. Cancelling to resize would lose
        # queue priority, and near the limit it never settles: room() conservatively counts
        # the quote being replaced, so the size would flip back and forth every tick.
        for side, px in ((Side.BUY, bid_px), (Side.SELL, ask_px)):
            if px is None:
                continue
            resting = sum(
                o.remaining for o in self.open_orders.values() if o.side is side and o.price == px
            )
            if (qty := min(self.size - resting, self.room(side))) > 0:
                self.place(side, qty, px)

    def _others_at(self, side: Side, price: int, total: int) -> bool:
        """Whether anyone but us rests at ``price`` on ``side`` (from the level's size)."""
        ours = sum(
            o.remaining for o in self.open_orders.values() if o.side is side and o.price == price
        )
        return total > ours
