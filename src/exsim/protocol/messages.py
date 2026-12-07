"""Typed protocol messages and strict validation.

Every message is a frozen dataclass with a ``TYPE`` tag. On the wire it is a JSON object with
a ``"type"`` field plus one key per dataclass field. Parsing is strict: unknown fields,
missing fields, wrong JSON types (including ``true`` where an integer is expected, or
``1.0`` for an integer) and out-of-range values are all rejected with a ``MessageError``
naming the field. ``docs/PROTOCOL.md`` describes the same schema for humans.
"""

from __future__ import annotations

import dataclasses
import re
import types
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, ClassVar, Union, cast, get_args, get_origin, get_type_hints

from exsim.engine.types import CancelReason, OrderType, Side
from exsim.protocol.framing import JsonObject

MAX_PRICE = 1_000_000_000
MAX_QUANTITY = 1_000_000
MAX_CLIENT_ORDER_ID = 2**53 - 1  # largest integer every JSON implementation round-trips
NAME_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,32}")


class MessageError(ValueError):
    """A payload does not match the protocol schema."""

    def __init__(self, reason: str, client_order_id: int | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.client_order_id = client_order_id


class RejectCode(StrEnum):
    """Machine-readable reasons carried in ``reject`` and ``error`` messages."""

    INVALID_MESSAGE = "invalid_message"
    NOT_AUTHENTICATED = "not_authenticated"
    ALREADY_AUTHENTICATED = "already_authenticated"
    NAME_IN_USE = "name_in_use"
    BAD_TOKEN = "bad_token"
    SESSION_CLOSED = "session_closed"
    DUPLICATE_CLIENT_ORDER_ID = "duplicate_client_order_id"
    UNKNOWN_ORDER = "unknown_order"
    POSITION_LIMIT = "position_limit"
    MAX_OPEN_ORDERS = "max_open_orders"
    INVALID_QUANTITY = "invalid_quantity"
    INVALID_PRICE = "invalid_price"
    SLOW_CONSUMER = "slow_consumer"
    SERVER_FULL = "server_full"


def _int(lo: int, hi: int) -> dict[str, Any]:
    return {"min": lo, "max": hi}


# --------------------------------------------------------------------------------------
# Client -> server
# --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Hello:
    """First message on every connection: identifies the bot."""

    TYPE: ClassVar[str] = "hello"
    name: str = field(metadata={"pattern": NAME_PATTERN})
    token: str | None = field(default=None, metadata={"max_len": 128})


@dataclass(frozen=True, slots=True)
class NewOrder:
    """Submit an order. ``price`` is required for limit orders and forbidden for market."""

    TYPE: ClassVar[str] = "new_order"
    client_order_id: int = field(metadata=_int(0, MAX_CLIENT_ORDER_ID))
    side: Side
    order_type: OrderType
    quantity: int = field(metadata=_int(1, MAX_QUANTITY))
    price: int | None = field(default=None, metadata=_int(1, MAX_PRICE))

    def __post_init__(self) -> None:
        if self.order_type is OrderType.LIMIT and self.price is None:
            raise MessageError("price: required for limit orders", self.client_order_id)
        if self.order_type is OrderType.MARKET and self.price is not None:
            raise MessageError("price: not allowed for market orders", self.client_order_id)


@dataclass(frozen=True, slots=True)
class Cancel:
    """Cancel one of this bot's resting orders by its client order id."""

    TYPE: ClassVar[str] = "cancel"
    client_order_id: int = field(metadata=_int(0, MAX_CLIENT_ORDER_ID))


@dataclass(frozen=True, slots=True)
class CancelAll:
    """Cancel all of this bot's resting orders."""

    TYPE: ClassVar[str] = "cancel_all"


type ClientMessage = Hello | NewOrder | Cancel | CancelAll

# --------------------------------------------------------------------------------------
# Server -> client
# --------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Welcome:
    """Reply to a successful ``hello``. Reports the account state (it survives reconnects)."""

    TYPE: ClassVar[str] = "welcome"
    name: str
    position_limit: int
    max_open_orders: int
    reference_price: int
    price_band: int | None
    last_trade: int | None
    session_open: bool
    position: int
    cash: int


@dataclass(frozen=True, slots=True)
class Ack:
    """The order was accepted by the matching engine."""

    TYPE: ClassVar[str] = "ack"
    client_order_id: int
    order_id: int


@dataclass(frozen=True, slots=True)
class Reject:
    """A request was refused. ``client_order_id`` is set when the request carried one."""

    TYPE: ClassVar[str] = "reject"
    reason: RejectCode
    detail: str
    client_order_id: int | None = None


@dataclass(frozen=True, slots=True)
class FillReport:
    """Part or all of one of this bot's orders traded. Position and cash are post-trade."""

    TYPE: ClassVar[str] = "fill"
    client_order_id: int
    order_id: int
    side: Side
    price: int
    quantity: int
    remaining: int
    position: int
    cash: int


@dataclass(frozen=True, slots=True)
class Cancelled:
    """One of this bot's orders (or its unfilled remainder) is gone and will not trade."""

    TYPE: ClassVar[str] = "cancelled"
    client_order_id: int
    order_id: int
    remaining: int
    reason: CancelReason


@dataclass(frozen=True, slots=True)
class BookUpdate:
    """Market data: the top of book changed. ``seq`` is shared with ``trade`` messages."""

    TYPE: ClassVar[str] = "book"
    seq: int
    bid_price: int | None
    bid_quantity: int
    ask_price: int | None
    ask_quantity: int


@dataclass(frozen=True, slots=True)
class Trade:
    """Market data: a trade printed. ``aggressor`` is the taker's side."""

    TYPE: ClassVar[str] = "trade"
    seq: int
    price: int
    quantity: int
    aggressor: Side


@dataclass(frozen=True, slots=True)
class SessionState:
    """Trading opened or closed. Orders are rejected while closed."""

    TYPE: ClassVar[str] = "session"
    open: bool


@dataclass(frozen=True, slots=True)
class Error:
    """Fatal protocol error. The server closes the connection after sending it."""

    TYPE: ClassVar[str] = "error"
    reason: RejectCode
    detail: str


type ServerMessage = (
    Welcome | Ack | Reject | FillReport | Cancelled | BookUpdate | Trade | SessionState | Error
)

CLIENT_TYPES: dict[str, type[Any]] = {cls.TYPE: cls for cls in (Hello, NewOrder, Cancel, CancelAll)}
SERVER_TYPES: dict[str, type[Any]] = {
    cls.TYPE: cls
    for cls in (Welcome, Ack, Reject, FillReport, Cancelled, BookUpdate, Trade, SessionState, Error)
}

# --------------------------------------------------------------------------------------
# Encoding and decoding
# --------------------------------------------------------------------------------------


def to_wire(message: ClientMessage | ServerMessage) -> JsonObject:
    """Convert a message to its JSON object form."""
    out: JsonObject = {"type": message.TYPE}
    for f in dataclasses.fields(message):
        out[f.name] = getattr(message, f.name)
    return out


def parse_client_message(payload: JsonObject) -> ClientMessage:
    """Validate and convert a client payload. Raises ``MessageError`` on any problem."""
    return cast(ClientMessage, _parse(payload, CLIENT_TYPES))


def parse_server_message(payload: JsonObject) -> ServerMessage:
    """Validate and convert a server payload. Raises ``MessageError`` on any problem."""
    return cast(ServerMessage, _parse(payload, SERVER_TYPES))


def _parse(payload: JsonObject, registry: dict[str, type[Any]]) -> object:
    raw_coid = payload.get("client_order_id")
    # Only echo an id back if it is one the client could legitimately use.
    coid = raw_coid if type(raw_coid) is int and 0 <= raw_coid <= MAX_CLIENT_ORDER_ID else None
    tag = payload.get("type")
    if not isinstance(tag, str):
        raise MessageError("type: missing or not a string", coid)
    cls = registry.get(tag)
    if cls is None:
        raise MessageError(f"type: unknown message type {_clip(tag)}", coid)

    hints = _hints(cls)
    fields = dataclasses.fields(cls)
    extra = set(payload) - {f.name for f in fields} - {"type"}
    if extra:
        # ascii() escapes non-ASCII and lone surrogates; plain names read as-is.
        raise MessageError(f"{ascii(sorted(extra)[0])[1:-1][:40]}: unknown field", coid)

    kwargs: dict[str, object] = {}
    for f in fields:
        if f.name not in payload:
            if f.default is dataclasses.MISSING:
                raise MessageError(f"{f.name}: missing", coid)
            continue
        kwargs[f.name] = _check(f.name, payload[f.name], hints[f.name], f.metadata, coid)
    result: object = cls(**kwargs)
    return result


def _clip(text: str, limit: int = 40) -> str:
    """Quote client-supplied text for an error detail, truncated so replies stay small."""
    return repr(text if len(text) <= limit else text[:limit] + "...")


_HINT_CACHE: dict[type[Any], dict[str, object]] = {}


def _hints(cls: type[Any]) -> dict[str, object]:
    hints = _HINT_CACHE.get(cls)
    if hints is None:
        hints = get_type_hints(cls)
        _HINT_CACHE[cls] = hints
    return hints


def _check(
    name: str, value: object, hint: object, meta: Mapping[str, Any], coid: int | None
) -> object:
    """Validate one field value against its annotation and metadata."""
    if get_origin(hint) in (Union, types.UnionType):
        if value is None:
            return None
        (hint,) = (a for a in get_args(hint) if a is not type(None))
    if hint is bool:
        if type(value) is not bool:
            raise MessageError(f"{name}: expected boolean", coid)
        return value
    if hint is int:
        return _check_int(name, value, meta, coid)
    if hint is str:
        return _check_str(name, value, meta, coid)
    if isinstance(hint, type) and issubclass(hint, StrEnum):
        return _check_enum(name, value, hint, coid)
    raise TypeError(f"unsupported field type {hint!r} for {name}")  # pragma: no cover


def _check_int(name: str, value: object, meta: Mapping[str, Any], coid: int | None) -> int:
    # type() rather than isinstance(): JSON true/false decode to bool, a subclass of int.
    if type(value) is not int:
        raise MessageError(f"{name}: expected integer", coid)
    lo: int | None = meta.get("min")
    hi: int | None = meta.get("max")
    if (lo is not None and value < lo) or (hi is not None and value > hi):
        raise MessageError(f"{name}: must be between {lo} and {hi}", coid)
    return value


def _check_str(name: str, value: object, meta: Mapping[str, Any], coid: int | None) -> str:
    if type(value) is not str:
        raise MessageError(f"{name}: expected string", coid)
    pattern: re.Pattern[str] | None = meta.get("pattern")
    if pattern is not None and not pattern.fullmatch(value):
        raise MessageError(f"{name}: must match {pattern.pattern}", coid)
    max_len: int | None = meta.get("max_len")
    if max_len is not None and len(value) > max_len:
        raise MessageError(f"{name}: longer than {max_len}", coid)
    return value


def _check_enum(name: str, value: object, enum: type[StrEnum], coid: int | None) -> StrEnum:
    if type(value) is not str:
        raise MessageError(f"{name}: expected string", coid)
    try:
        return enum(value)
    except ValueError:
        allowed = ", ".join(m.value for m in enum)
        raise MessageError(f"{name}: must be one of {allowed}", coid) from None
