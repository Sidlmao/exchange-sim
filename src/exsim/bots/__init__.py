"""Example trading bots."""

from exsim.bots.market_maker import MarketMaker
from exsim.bots.mean_reversion import MeanReversion
from exsim.bots.momentum import Momentum
from exsim.bots.random_trader import RandomTrader
from exsim.sdk import Bot

BOTS: dict[str, type[Bot]] = {
    "random": RandomTrader,
    "market_maker": MarketMaker,
    "momentum": Momentum,
    "mean_reversion": MeanReversion,
}
"""Registry of example strategies by short name. Each takes ``(name, seed=None)``."""

__all__ = ["BOTS", "MarketMaker", "MeanReversion", "Momentum", "RandomTrader"]
