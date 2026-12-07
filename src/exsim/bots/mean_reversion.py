"""Mean reversion: fades moves away from an exponential moving average."""

from typing import override

from exsim.sdk import Bot, Side, Trade


class MeanReversion(Bot):
    """Tracks an EMA of trade prices and leans against deviations from it.

    Target position is ``-scale * (price - ema)``, capped at ``max_position``: the further
    price runs above its average, the shorter the bot wants to be. Orders are passive
    limits at the touch, so the bot also earns the spread when it is right.
    """

    timer_interval = 0.5
    alpha = 0.05
    scale = 4
    max_position = 40

    def __init__(self, name: str, seed: int | None = None) -> None:
        super().__init__(name)
        self.ema: float | None = None
        self.working: tuple[Side, int, int] | None = None  # (side, price, qty) last sent

    @override
    def on_trade(self, trade: Trade) -> None:
        if self.ema is None:
            self.ema = float(trade.price)
        else:
            self.ema += self.alpha * (trade.price - self.ema)

    @override
    def on_timer(self) -> None:
        if self.ema is None or self.last_trade is None:
            return
        raw = -self.scale * (self.last_trade - self.ema)
        target = max(-self.max_position, min(self.max_position, round(raw)))
        delta = target - self.position
        side = Side.BUY if delta > 0 else Side.SELL
        touch = self.best_bid if side is Side.BUY else self.best_ask
        want = None
        if delta != 0 and touch is not None:
            want = (side, self.clamp_to_band(touch), min(abs(delta), 10))
        if want == self.working and (self.open_orders or want is None):
            return  # keep our place in the queue rather than cancel and rejoin at the back
        if self.open_orders:
            self.cancel_all()
        self.working = None
        if want is not None and (qty := min(want[2], self.room(side))) > 0:
            self.place(side, qty, want[1])
            self.working = want
