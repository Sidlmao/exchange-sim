"""Leaderboard formatting and end-of-session consistency checks (pure functions)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from exsim.server.exchange import Standing

TICK_DOLLARS = 0.01
"""Dollar value of one price tick. Prices are integer cents."""


def dollars(ticks: int) -> str:
    """Format an amount in ticks (cents) as dollars, e.g. ``-1234`` -> ``-$12.34``."""
    sign = "-" if ticks < 0 else ""
    whole, cents = divmod(abs(ticks), 100)
    return f"{sign}${whole:,}.{cents:02d}"


def format_leaderboard(standings: Sequence[Standing], title: str = "Leaderboard") -> str:
    """Render standings (already sorted best first) as a fixed-width text table."""
    headers = ("#", "Bot", "P&L", "Position", "Cash", "Trades", "Volume")
    rows = [
        (
            str(rank),
            s.name,
            dollars(s.pnl),
            f"{s.position:+d}",
            dollars(s.cash),
            str(s.trades),
            str(s.volume),
        )
        for rank, s in enumerate(standings, start=1)
    ]
    widths = [max([len(h), *(len(r[i]) for r in rows)]) for i, h in enumerate(headers)]
    left = {1}  # bot names left-aligned, numbers right-aligned

    def line(cells: Sequence[str]) -> str:
        return "  ".join(
            c.ljust(w) if i in left else c.rjust(w)
            for i, (c, w) in enumerate(zip(cells, widths, strict=True))
        )

    mark = f"mark {dollars(standings[0].mark)}" if standings else "no bots"
    out = [f"{title} ({mark})", line(headers), line(["-" * w for w in widths])]
    out += [line(r) for r in rows]
    return "\n".join(out)


@dataclass(frozen=True, slots=True)
class ConsistencyReport:
    """Results of the end-of-session accounting checks."""

    position_sum: int
    cash_sum: int
    pnl_sum: int
    max_abs_position: int
    position_limit: int

    @property
    def ok(self) -> bool:
        """True if every check passed."""
        return (
            self.position_sum == 0
            and self.cash_sum == 0
            and self.pnl_sum == 0
            and self.max_abs_position <= self.position_limit
        )

    def describe(self) -> str:
        """One-line human-readable summary."""
        status = "OK" if self.ok else "FAILED"
        return (
            f"consistency {status}: sum(position)={self.position_sum} "
            f"sum(cash)={self.cash_sum} sum(P&L)={self.pnl_sum} "
            f"peak |position|={self.max_abs_position} (limit {self.position_limit})"
        )


def check_consistency(standings: Sequence[Standing], position_limit: int) -> ConsistencyReport:
    """Verify the zero-sum identities and the position limit.

    Every trade moves ``q`` units and ``q * price`` cash between two bots, so positions and
    cash each sum to zero; all positions are valued at one mark, so P&L sums to zero too.
    """
    return ConsistencyReport(
        position_sum=sum(s.position for s in standings),
        cash_sum=sum(s.cash for s in standings),
        pnl_sum=sum(s.pnl for s in standings),
        # Peak over the whole session, not just the final position: a breach that was
        # unwound before the close must still fail the check.
        max_abs_position=max((s.peak_position for s in standings), default=0),
        position_limit=position_limit,
    )
