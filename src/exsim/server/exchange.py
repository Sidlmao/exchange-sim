"""The exchange's business logic: accounts, risk checks, and message generation.

``Exchange`` is synchronous and does no I/O. The asyncio server feeds it parsed client
messages and delivers whatever it returns. Keeping this layer pure means every rule that
affects money (position limits, fills, P&L) is tested without sockets or timing.

Every command returns an ``Outbox``: a list of ``(recipient, message)`` pairs in delivery
order, where ``recipient`` is a bot name or ``BROADCAST``.
"""

from __future__ import annotations

import hmac
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Final

from exsim.engine import (
    Event,
    Fill,
    MatchingEngine,
    OrderAccepted,
    OrderCancelled,
    OrderRejected,
    OrderType,
    RejectReason,
    Side,
    TopOfBook,
)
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
    Welcome,
)

BROADCAST: Final = None
type Recipient = str | None
type Outbox = list[tuple[Recipient, ServerMessage]]

_ENGINE_REJECTS: Final = {
    RejectReason.INVALID_QUANTITY: RejectCode.INVALID_QUANTITY,
    RejectReason.INVALID_PRICE: RejectCode.INVALID_PRICE,
    RejectReason.UNKNOWN_ORDER: RejectCode.UNKNOWN_ORDER,
    RejectReason.NOT_OWNER: RejectCode.UNKNOWN_ORDER,
}


@dataclass(frozen=True, slots=True)
class ExchangeConfig:
    """Venue parameters."""

    position_limit: int = 100
    """Maximum absolute position per bot, enforced before orders reach the book."""
    max_open_orders: int = 50
    """Maximum resting orders per bot."""
    reference_price: int = 10_000
    """Mark price before the first trade (the mark is otherwise the last trade price)."""
    token: str | None = None
    """Shared secret required in ``hello`` when set (ignored if ``bot_tokens`` is set)."""
    bot_tokens: Mapping[str, str] | None = None
    """Closed roster: only these names may connect, each with its own token."""
    max_accounts: int = 1_000
    """Distinct bot names the exchange will create accounts for."""
    price_band: int | None = 1_000
    """Limit orders must be priced within this many ticks of the current mark."""
    closing_vwap_volume: int = 200
    """The closing mark is the VWAP of the last this-many units traded (not trades: a
    window counted in trades could be filled cheaply with one-lot "dust" trades)."""
    recent_trades: int = 50
    """How many recent trades to keep for the leaderboard page."""

    def __post_init__(self) -> None:
        for name in ("position_limit", "max_open_orders", "reference_price", "max_accounts"):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
        if self.closing_vwap_volume <= 0 or self.recent_trades <= 0:
            raise ValueError("closing_vwap_volume and recent_trades must be positive")
        if self.price_band is not None and self.price_band <= 0:
            raise ValueError("price_band must be positive or None")


@dataclass(slots=True)
class Account:
    """One bot's state. Accounts outlive connections, so a bot can reconnect."""

    name: str
    position: int = 0
    cash: int = 0
    connected: bool = False
    trades: int = 0
    volume: int = 0
    rejects: int = 0
    rejects_by_reason: dict[str, int] = field(default_factory=dict)
    peak_position: int = 0
    """Largest absolute position ever held, so a limit breach can't hide by unwinding."""
    # Mapping between the bot's ids and the engine's, for live orders only.
    by_client_id: dict[int, int] = field(default_factory=dict)
    by_order_id: dict[int, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Standing:
    """One leaderboard row. ``pnl = cash + position * mark``."""

    name: str
    position: int
    cash: int
    mark: int
    pnl: int
    trades: int
    volume: int
    connected: bool
    peak_position: int = 0


@dataclass(frozen=True, slots=True)
class TradePrint:
    """A trade as shown on the leaderboard page."""

    seq: int
    price: int
    quantity: int
    buyer: str
    seller: str
    aggressor: Side


def _same_secret(given: str, expected: str) -> bool:
    """Constant-time comparison. ``surrogatepass`` so odd client strings can't raise."""
    return hmac.compare_digest(
        given.encode("utf-8", "surrogatepass"), expected.encode("utf-8", "surrogatepass")
    )


class AuthError(Exception):
    """``connect`` refused the bot."""

    def __init__(self, code: RejectCode, detail: str) -> None:
        super().__init__(detail)
        self.code = code
        self.detail = detail


class Exchange:
    """Accounts and risk around a single-instrument ``MatchingEngine``."""

    def __init__(self, config: ExchangeConfig | None = None) -> None:
        self.config = config or ExchangeConfig()
        self.engine = MatchingEngine()
        self.accounts: dict[str, Account] = {}
        self.session_open = False
        self.last_trade_price: int | None = None
        self.recent_trades: deque[TradePrint] = deque(maxlen=self.config.recent_trades)
        self.trade_count = 0
        self._seq = 0
        self._last_top = self.engine.top_of_book()
        self._closing_mark: int | None = None
        self._closing_window: deque[tuple[int, int]] = deque()  # (price, quantity), oldest first
        self._closing_window_volume = 0

    # ----------------------------------------------------------------------------------
    # Connection lifecycle
    # ----------------------------------------------------------------------------------

    def connect(self, name: str, token: str | None = None) -> Welcome:
        """Authenticate ``name``. Creates the account on first connect. Raises ``AuthError``."""
        roster = self.config.bot_tokens
        if roster is not None:
            if name not in roster:
                raise AuthError(RejectCode.BAD_TOKEN, f"{name!r} is not on the roster")
            expected: str | None = roster[name]
        else:
            expected = self.config.token
        if expected is not None and (token is None or not _same_secret(token, expected)):
            raise AuthError(RejectCode.BAD_TOKEN, "invalid token")
        account = self.accounts.get(name)
        if account is None:
            if len(self.accounts) >= self.config.max_accounts:
                raise AuthError(RejectCode.SERVER_FULL, "no more accounts can be created")
            account = self.accounts[name] = Account(name)
        elif account.connected:
            raise AuthError(RejectCode.NAME_IN_USE, f"{name!r} is already connected")
        account.connected = True
        return Welcome(
            name=name,
            position_limit=self.config.position_limit,
            max_open_orders=self.config.max_open_orders,
            reference_price=self.config.reference_price,
            price_band=self.config.price_band,
            last_trade=self.last_trade_price,
            session_open=self.session_open,
            position=account.position,
            cash=account.cash,
        )

    def disconnect(self, name: str) -> Outbox:
        """Mark ``name`` disconnected and cancel its resting orders (cancel-on-disconnect).

        The bot is gone, so only the market data side effects are returned.
        """
        account = self.accounts.get(name)
        if account is None or not account.connected:
            return []
        account.connected = False
        outbox = self._apply(self.engine.cancel_all(name))
        return [(r, m) for r, m in outbox if r is BROADCAST]

    # ----------------------------------------------------------------------------------
    # Session control
    # ----------------------------------------------------------------------------------

    def open_session(self) -> Outbox:
        """Start accepting orders."""
        if self.session_open:
            return []
        self.session_open = True
        # Each session's closing mark comes only from that session's trades.
        self._closing_mark = None
        self._closing_window.clear()
        self._closing_window_volume = 0
        return [(BROADCAST, SessionState(open=True))]

    def close_session(self) -> Outbox:
        """Stop accepting orders and cancel everything resting.

        The closing mark (VWAP of the last ``closing_vwap_volume`` units) is computed and
        frozen here, so the final leaderboard does not depend on what happens afterwards.
        """
        if not self.session_open:
            return []
        self._closing_mark = self._closing_vwap()
        self.session_open = False
        outbox: Outbox = [(BROADCAST, SessionState(open=False))]
        for name in sorted(self.accounts):
            outbox += self._apply(self.engine.cancel_all(name))
        return outbox

    # ----------------------------------------------------------------------------------
    # Order entry
    # ----------------------------------------------------------------------------------

    def handle(self, name: str, message: NewOrder | Cancel | CancelAll) -> Outbox:
        """Process one order-entry message from an authenticated, connected bot."""
        account = self.accounts[name]
        if not account.connected:
            raise RuntimeError(f"{name!r} is not connected")
        if isinstance(message, NewOrder):
            return self._new_order(account, message)
        if isinstance(message, Cancel):
            return self._cancel(account, message)
        return self._apply(self.engine.cancel_all(name))

    def _new_order(self, account: Account, msg: NewOrder) -> Outbox:
        coid = msg.client_order_id
        if not self.session_open:
            return self._reject(account, RejectCode.SESSION_CLOSED, "session is closed", coid)
        if coid in account.by_client_id:
            return self._reject(
                account,
                RejectCode.DUPLICATE_CLIENT_ORDER_ID,
                f"client_order_id {coid} is already live",
                coid,
            )
        if msg.order_type is OrderType.LIMIT and len(account.by_client_id) >= (
            self.config.max_open_orders
        ):
            return self._reject(
                account,
                RejectCode.MAX_OPEN_ORDERS,
                f"at most {self.config.max_open_orders} resting orders",
                coid,
            )
        band = self.config.price_band
        if msg.price is not None and band is not None:
            center = self.mark_price()
            if abs(msg.price - center) > band:
                return self._reject(
                    account,
                    RejectCode.INVALID_PRICE,
                    f"price {msg.price} is outside the band {center}±{band}",
                    coid,
                )
        worst = self._worst_case_position(account, msg.side, msg.quantity)
        if abs(worst) > self.config.position_limit:
            return self._reject(
                account,
                RejectCode.POSITION_LIMIT,
                f"worst-case position {worst} would exceed ±{self.config.position_limit}",
                coid,
            )
        if msg.order_type is OrderType.LIMIT:
            assert msg.price is not None  # guaranteed by NewOrder validation
            events = self.engine.submit_limit(account.name, msg.side, msg.price, msg.quantity)
        else:
            events = self.engine.submit_market(account.name, msg.side, msg.quantity)
        accepted = events[0]
        if isinstance(accepted, OrderAccepted):
            account.by_client_id[coid] = accepted.order_id
            account.by_order_id[accepted.order_id] = coid
        return self._apply(events, coid)

    def _worst_case_position(self, account: Account, side: Side, quantity: int) -> int:
        """Position if every resting order on ``side`` and this new order filled in full."""
        resting = self.engine.open_quantity(account.name, side)
        if side is Side.BUY:
            return account.position + resting + quantity
        return account.position - resting - quantity

    def _cancel(self, account: Account, msg: Cancel) -> Outbox:
        order_id = account.by_client_id.get(msg.client_order_id)
        if order_id is None:
            return self._reject(
                account,
                RejectCode.UNKNOWN_ORDER,
                f"no live order with client_order_id {msg.client_order_id}",
                msg.client_order_id,
            )
        return self._apply(self.engine.cancel(order_id, account.name), msg.client_order_id)

    def _reject(self, account: Account, code: RejectCode, detail: str, coid: int | None) -> Outbox:
        account.rejects += 1
        account.rejects_by_reason[code.value] = account.rejects_by_reason.get(code.value, 0) + 1
        return [(account.name, Reject(code, detail, coid))]

    # ----------------------------------------------------------------------------------
    # Engine events -> accounts and messages
    # ----------------------------------------------------------------------------------

    def _apply(self, events: list[Event], request_coid: int | None = None) -> Outbox:
        outbox: Outbox = []
        for event in events:
            if isinstance(event, OrderAccepted):
                coid = self.accounts[event.owner].by_order_id[event.order_id]
                outbox.append((event.owner, Ack(coid, event.order_id)))
            elif isinstance(event, Fill):
                outbox += self._on_fill(event)
            elif isinstance(event, OrderCancelled):
                outbox.append(self._on_cancel(event))
            elif isinstance(event, OrderRejected):
                account = self.accounts[event.owner]
                code = _ENGINE_REJECTS[event.reason]
                outbox += self._reject(account, code, event.reason.value, request_coid)
            # OrderRested needs no message: the ack already told the bot the order is live.
        top = self.engine.top_of_book()
        if top != self._last_top:
            self._last_top = top
            outbox.append((BROADCAST, self._book_update(top)))
        return outbox

    def _on_fill(self, fill: Fill) -> Outbox:
        notional = fill.price * fill.quantity
        buyer, seller = self.accounts[fill.buyer], self.accounts[fill.seller]
        buyer.position += fill.quantity
        buyer.cash -= notional
        seller.position -= fill.quantity
        seller.cash += notional
        for acct in (buyer, seller):
            acct.trades += 1
            acct.volume += fill.quantity
            acct.peak_position = max(acct.peak_position, abs(acct.position))
        self.last_trade_price = fill.price
        self.trade_count += 1

        maker_side = fill.taker_side.opposite
        outbox: Outbox = []
        for owner, order_id, side, remaining in (
            (fill.taker_owner, fill.taker_order_id, fill.taker_side, fill.taker_remaining),
            (fill.maker_owner, fill.maker_order_id, maker_side, fill.maker_remaining),
        ):
            acct = self.accounts[owner]
            coid = acct.by_order_id.pop(order_id) if remaining == 0 else acct.by_order_id[order_id]
            if remaining == 0:
                del acct.by_client_id[coid]
            report = FillReport(
                client_order_id=coid,
                order_id=order_id,
                side=side,
                price=fill.price,
                quantity=fill.quantity,
                remaining=remaining,
                position=acct.position,
                cash=acct.cash,
            )
            outbox.append((owner, report))
        self._seq += 1
        self.recent_trades.appendleft(
            TradePrint(
                self._seq, fill.price, fill.quantity, buyer.name, seller.name, fill.taker_side
            )
        )
        self._record_for_close(fill.price, fill.quantity)
        outbox.append((BROADCAST, Trade(self._seq, fill.price, fill.quantity, fill.taker_side)))
        return outbox

    def _on_cancel(self, event: OrderCancelled) -> tuple[Recipient, ServerMessage]:
        acct = self.accounts[event.owner]
        coid = acct.by_order_id.pop(event.order_id)
        del acct.by_client_id[coid]
        return (event.owner, Cancelled(coid, event.order_id, event.remaining, event.reason))

    def _book_update(self, top: TopOfBook) -> BookUpdate:
        self._seq += 1
        return BookUpdate(
            seq=self._seq,
            bid_price=top.bid_price,
            bid_quantity=top.bid_quantity,
            ask_price=top.ask_price,
            ask_quantity=top.ask_quantity,
        )

    # ----------------------------------------------------------------------------------
    # Valuation
    # ----------------------------------------------------------------------------------

    def mark_price(self) -> int:
        """Price used to value positions.

        While the session is open: the last trade price, or the reference price before
        any trade. After close: the closing VWAP frozen at the moment of closing.

        Quotes never move the mark. Quoting is free, so any mark built from the book (the
        mid, even with a spread cap) can be walked by one bot leapfrogging its own bid and
        ask without ever trading. A trade needs a real counterparty: self-trade prevention
        stops a bot printing against itself, and the roster stops one competitor running
        two names.
        """
        if not self.session_open and self._closing_mark is not None:
            return self._closing_mark
        if self.last_trade_price is not None:
            return self.last_trade_price
        return self.config.reference_price

    def _record_for_close(self, price: int, quantity: int) -> None:
        """Keep just enough recent trades to cover the last ``closing_vwap_volume`` units."""
        window = self._closing_window
        window.append((price, quantity))
        self._closing_window_volume += quantity
        target = self.config.closing_vwap_volume
        while self._closing_window_volume - window[0][1] >= target:
            self._closing_window_volume -= window.popleft()[1]

    def _closing_vwap(self) -> int:
        """VWAP (floor) of the last ``closing_vwap_volume`` units; the live mark if none.

        The oldest trade in the window may be only partly inside it; it is weighted by the
        part that is.
        """
        window = self._closing_window
        if not window:
            return self.mark_price()
        excess = max(0, self._closing_window_volume - self.config.closing_vwap_volume)
        notional = sum(p * q for p, q in window) - window[0][0] * excess
        return notional // (self._closing_window_volume - excess)

    def standings(self) -> list[Standing]:
        """Leaderboard rows, best P&L first (ties broken by name for determinism)."""
        mark = self.mark_price()
        rows = [
            Standing(
                name=a.name,
                position=a.position,
                cash=a.cash,
                mark=mark,
                pnl=a.cash + a.position * mark,
                trades=a.trades,
                volume=a.volume,
                connected=a.connected,
                peak_position=a.peak_position,
            )
            for a in self.accounts.values()
        ]
        rows.sort(key=lambda s: (-s.pnl, s.name))
        return rows

    def book_snapshot(self) -> BookUpdate:
        """Return the current top of book as a market data message (no new sequence)."""
        top = self._last_top
        return BookUpdate(
            seq=self._seq,
            bid_price=top.bid_price,
            bid_quantity=top.bid_quantity,
            ask_price=top.ask_price,
            ask_quantity=top.ask_quantity,
        )

    @property
    def seq(self) -> int:
        """Last market data sequence number issued."""
        return self._seq


__all__ = [
    "BROADCAST",
    "Account",
    "AuthError",
    "Exchange",
    "ExchangeConfig",
    "Outbox",
    "Recipient",
    "Standing",
    "TradePrint",
]
