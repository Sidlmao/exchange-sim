"""Momentum: follows short-term trends in trade prices."""

from collections import deque
from typing import override

from exsim.sdk import Bot, Side, Trade


class Momentum(Bot):
    """Compares a fast and a slow moving average of trade prices.

    Fast above slow by more than ``threshold`` ticks means an uptrend: target a long
    position. Below means a downtrend: target short. In between: flatten. Trades with
    market orders, sized to move toward the target.
    """

    timer_interval = 0.5
    fast, slow = 5, 20
    threshold = 1.0
    target = 30

    def __init__(self, name: str, seed: int | None = None) -> None:
        super().__init__(name)
        self.prices: deque[int] = deque(maxlen=self.slow)

    @override
    def on_trade(self, trade: Trade) -> None:
        self.prices.append(trade.price)

    @override
    def on_timer(self) -> None:
        if len(self.prices) < self.slow or self.open_orders:
            return
        fast = sum(list(self.prices)[-self.fast :]) / self.fast
        slow = sum(self.prices) / self.slow
        want = self.target if fast - slow > self.threshold else 0
        want = -self.target if slow - fast > self.threshold else want
        delta = want - self.position
        side = Side.BUY if delta > 0 else Side.SELL
        if (qty := min(abs(delta), 10, self.room(side))) > 0:
            self.place(side, qty, None)
