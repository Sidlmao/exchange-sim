"""Random trader: noise flow around a private belief that follows a random walk."""

import random
from typing import override

from exsim.sdk import Bot, Side


class RandomTrader(Bot):
    """Each tick, maybe sends a small order near its drifting belief of fair value.

    The belief is a random walk with a gentle pull (``anchor``) toward the exchange's mark,
    so it wanders and creates trends for the other bots to react to, but can't drift
    arbitrarily far from where the market actually trades. About 30% of orders are market
    orders. Limit orders are cancelled oldest first so at most ``max_live`` rest, and the
    bot first cancels its own resting orders that a new order would cross, so it never
    wastes flow on self-trade prevention.
    """

    timer_interval = 0.1
    max_live = 6
    anchor = 0.05

    def __init__(self, name: str, seed: int | None = None) -> None:
        super().__init__(name)
        self.rng = random.Random(seed)
        self.belief: float | None = None

    @override
    def on_timer(self) -> None:
        if self.belief is None:
            self.belief = float(self.fair_price())
        self.belief += self.rng.gauss(0, 1.5) + self.anchor * (self.mark() - self.belief)
        if self.rng.random() > 0.8:
            return
        side = Side.BUY if self.rng.random() < 0.5 else Side.SELL
        price: int | None = None
        if self.rng.random() >= 0.3:
            # Biased toward crossing: buys mostly at or above belief, sells at or below.
            offset = self.rng.randint(-2, 3)
            price = self.clamp_to_band(
                round(self.belief) + (offset if side is Side.BUY else -offset)
            )
        self._cancel_own_crossing(side, price)
        qty = min(self.rng.randint(1, 5), self.room(side))
        if qty == 0:
            return
        if price is not None:
            resting = sorted(c for c, o in self.open_orders.items() if o.price is not None)
            while len(resting) >= self.max_live:
                self.cancel(resting.pop(0))
        self.place(side, qty, price)

    def _cancel_own_crossing(self, side: Side, price: int | None) -> None:
        """Cancel own resting orders on the other side that an order at ``price`` would hit."""
        for coid, o in list(self.open_orders.items()):
            if o.side is side or o.price is None:
                continue
            crosses = price is None or (o.price <= price if side is Side.BUY else o.price >= price)
            if crosses:
                self.cancel(coid)
