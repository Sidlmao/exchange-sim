"""Framing and message schema tests."""

import asyncio
import dataclasses
import json
import struct
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from exsim.engine import CancelReason, OrderType, Side
from exsim.protocol.framing import (
    MAX_FRAME_SIZE,
    FrameDecoder,
    FrameError,
    PayloadError,
    decode_payload,
    encode_frame,
    read_frame,
)
from exsim.protocol.messages import (
    CLIENT_TYPES,
    SERVER_TYPES,
    Ack,
    BookUpdate,
    Cancel,
    CancelAll,
    Cancelled,
    Error,
    FillReport,
    Hello,
    MessageError,
    NewOrder,
    Reject,
    RejectCode,
    SessionState,
    Trade,
    Welcome,
    parse_client_message,
    parse_server_message,
    to_wire,
)

# ------------------------------------------------------------------------------------------
# Framing
# ------------------------------------------------------------------------------------------

json_scalars = st.none() | st.booleans() | st.integers(-(2**53), 2**53) | st.text(max_size=20)
json_objects = st.dictionaries(
    st.text(max_size=10),
    st.recursive(
        json_scalars,
        lambda kids: st.lists(kids, max_size=4) | st.dictionaries(st.text(max_size=5), kids),
        max_leaves=10,
    ),
    max_size=6,
)


class TestFraming:
    def test_header_is_big_endian_length(self) -> None:
        frame = encode_frame({"a": 1})
        body = b'{"a":1}'
        assert frame == struct.pack(">I", len(body)) + body

    @given(st.lists(json_objects, max_size=5), st.data())
    def test_decoder_handles_arbitrary_chunking(
        self, payloads: list[dict[str, object]], data: st.DataObject
    ) -> None:
        stream = b"".join(encode_frame(p) for p in payloads)
        cuts = sorted(data.draw(st.lists(st.integers(0, len(stream)), max_size=8)))
        decoder = FrameDecoder()
        out: list[dict[str, object]] = []
        prev = 0
        for cut in [*cuts, len(stream)]:
            out += decoder.feed(stream[prev:cut])
            prev = cut
        assert out == payloads
        assert decoder.buffered == 0

    def test_zero_length_frame_rejected(self) -> None:
        with pytest.raises(FrameError, match="empty"):
            FrameDecoder().feed(struct.pack(">I", 0))

    def test_oversize_frame_rejected_from_header_alone(self) -> None:
        with pytest.raises(FrameError, match="exceeds"):
            FrameDecoder().feed(struct.pack(">I", MAX_FRAME_SIZE + 1))

    def test_encoding_oversize_payload_rejected(self) -> None:
        with pytest.raises(FrameError):
            encode_frame({"x": "a" * MAX_FRAME_SIZE})

    @pytest.mark.parametrize(
        "body",
        [
            b"[1,2]",
            b"42",
            b'"s"',
            b"{bad json",
            b"\xff\xfe",
            b'{"x": NaN}',
            b'{"x": Infinity}',
            b'{"x": 1e400}',
        ],
    )
    def test_non_object_or_invalid_payload_rejected(self, body: bytes) -> None:
        with pytest.raises(PayloadError):
            decode_payload(body)

    def test_encoding_nan_rejected(self) -> None:
        with pytest.raises(ValueError, match="JSON compliant"):
            encode_frame({"x": float("nan")})

    async def test_read_frame_eof_and_partial(self) -> None:
        reader = asyncio.StreamReader()
        reader.feed_data(encode_frame({"a": 1}))
        reader.feed_eof()
        assert await read_frame(reader) == {"a": 1}
        assert await read_frame(reader) is None

        partial_header = asyncio.StreamReader()
        partial_header.feed_data(b"\x00\x00")
        partial_header.feed_eof()
        with pytest.raises(FrameError, match="mid-header"):
            await read_frame(partial_header)

        partial_body = asyncio.StreamReader()
        partial_body.feed_data(encode_frame({"a": 1})[:-2])
        partial_body.feed_eof()
        with pytest.raises(FrameError, match="mid-frame"):
            await read_frame(partial_body)

    async def test_read_frame_rejects_bad_length(self) -> None:
        reader = asyncio.StreamReader()
        reader.feed_data(struct.pack(">I", MAX_FRAME_SIZE + 1))
        with pytest.raises(FrameError):
            await read_frame(reader)


# ------------------------------------------------------------------------------------------
# Messages
# ------------------------------------------------------------------------------------------


def order(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "type": "new_order",
        "client_order_id": 7,
        "side": "buy",
        "order_type": "limit",
        "price": 10_000,
        "quantity": 5,
    }
    base.update(overrides)
    return {k: v for k, v in base.items() if v is not ...}


class TestClientMessages:
    def test_valid_messages(self) -> None:
        assert parse_client_message(order()) == NewOrder(7, Side.BUY, OrderType.LIMIT, 5, 10_000)
        assert parse_client_message(order(order_type="market", price=...)) == NewOrder(
            7, Side.BUY, OrderType.MARKET, 5
        )
        assert parse_client_message({"type": "cancel", "client_order_id": 3}) == Cancel(3)
        assert parse_client_message({"type": "cancel_all"}) == CancelAll()
        assert parse_client_message({"type": "hello", "name": "bot_1-x"}) == Hello("bot_1-x")
        assert parse_client_message({"type": "hello", "name": "b", "token": "t"}) == Hello("b", "t")

    @pytest.mark.parametrize(
        ("payload", "fragment"),
        [
            ({}, "type: missing"),
            ({"type": 5}, "type: missing"),
            ({"type": "nope"}, "unknown message type"),
            (order(price=...), "price: required"),
            (order(price=None), "price: required"),
            (order(order_type="market"), "price: not allowed"),
            (order(quantity=0), "quantity: must be between"),
            (order(quantity=1_000_001), "quantity: must be between"),
            (order(quantity=5.0), "quantity: expected integer"),
            (order(quantity=True), "quantity: expected integer"),
            (order(quantity="5"), "quantity: expected integer"),
            (order(price=0), "price: must be between"),
            (order(price=10.5), "price: expected integer"),
            (order(side="BUY"), "side: must be one of"),
            (order(side=1), "side: expected string"),
            (order(order_type="stop"), "order_type: must be one of"),
            (order(client_order_id=-1), "client_order_id: must be between"),
            (order(client_order_id=2**53), "client_order_id: must be between"),
            (order(client_order_id=...), "client_order_id: missing"),
            (order(qty=5), "qty: unknown field"),
            ({"type": "hello", "name": ""}, "name: must match"),
            ({"type": "hello", "name": "has space"}, "name: must match"),
            ({"type": "hello", "name": "x" * 33}, "name: must match"),
            ({"type": "hello", "name": "ok", "token": "t" * 129}, "token: longer than"),
            ({"type": "hello"}, "name: missing"),
            ({"type": "cancel_all", "x": 1}, "x: unknown field"),
        ],
    )
    def test_invalid_messages(self, payload: dict[str, object], fragment: str) -> None:
        with pytest.raises(MessageError, match=fragment):
            parse_client_message(payload)

    def test_error_carries_client_order_id_when_present(self) -> None:
        with pytest.raises(MessageError) as info:
            parse_client_message(order(quantity=0))
        assert info.value.client_order_id == 7
        with pytest.raises(MessageError) as info:
            parse_client_message(order(client_order_id="7"))
        assert info.value.client_order_id is None

    def test_server_types_not_accepted_from_clients(self) -> None:
        with pytest.raises(MessageError, match="unknown message type"):
            parse_client_message({"type": "ack", "client_order_id": 1, "order_id": 1})


SERVER_MESSAGES = [
    Welcome("a", 100, 50, 10_000, 1_000, 10_050, True, -3, 30_000),
    Ack(1, 2),
    Reject(RejectCode.POSITION_LIMIT, "too big", 4),
    Reject(RejectCode.INVALID_MESSAGE, "bad"),
    FillReport(1, 2, Side.SELL, 10_001, 3, 0, -3, 30_003),
    Cancelled(1, 2, 5, CancelReason.SELF_TRADE),
    BookUpdate(9, None, 0, 10_001, 4),
    Trade(10, 10_001, 3, Side.BUY),
    SessionState(open=False),
    Error(RejectCode.SLOW_CONSUMER, "queue full"),
]


class TestServerMessages:
    @pytest.mark.parametrize("message", SERVER_MESSAGES, ids=lambda m: type(m).__name__)
    def test_round_trip_through_json(self, message: object) -> None:
        wire = json.loads(encode_frame(to_wire(message))[4:])  # type: ignore[arg-type]
        assert parse_server_message(wire) == message

    def test_wire_shape(self) -> None:
        assert to_wire(Trade(1, 100, 2, Side.SELL)) == {
            "type": "trade",
            "seq": 1,
            "price": 100,
            "quantity": 2,
            "aggressor": "sell",
        }

    def test_bool_field_validated(self) -> None:
        with pytest.raises(MessageError, match="open: expected boolean"):
            parse_server_message({"type": "session", "open": 1})


class TestHardening:
    """Regressions from the milestone 2 review."""

    def test_deep_nesting_is_a_payload_error(self) -> None:
        with pytest.raises(PayloadError):
            decode_payload(b"[" * 50_000 + b"]" * 50_000)

    def test_utf16_rejected(self) -> None:
        with pytest.raises(PayloadError, match="UTF-8"):
            decode_payload('{"type":"hello","name":"a"}'.encode("utf-16"))

    def test_non_ascii_encoded_as_utf8(self) -> None:
        frame = encode_frame({"detail": "é"})
        assert "é".encode() in frame

    def test_out_of_range_client_order_id_not_echoed(self) -> None:
        for bad in (10**300, -5):
            with pytest.raises(MessageError) as info:
                parse_client_message(order(client_order_id=bad))
            assert info.value.client_order_id is None

    def test_echoed_text_is_clipped(self) -> None:
        with pytest.raises(MessageError) as info:
            parse_client_message({"type": "x" * 10_000})
        assert len(info.value.reason) < 100
        with pytest.raises(MessageError) as info:
            parse_client_message({"type": "cancel_all", "y" * 10_000: 1})
        assert len(info.value.reason) < 100


def test_protocol_doc_mentions_every_message_field_and_code() -> None:
    """docs/PROTOCOL.md is hand-written; fail if it drifts from the dataclasses."""
    doc = (Path(__file__).parent.parent / "docs" / "PROTOCOL.md").read_text()
    for tag, cls in {**CLIENT_TYPES, **SERVER_TYPES}.items():
        assert f"`{tag}`" in doc, f"message type {tag} missing from PROTOCOL.md"
        for f in dataclasses.fields(cls):
            assert f"`{f.name}`" in doc, f"field {tag}.{f.name} missing from PROTOCOL.md"
    for code in RejectCode:
        assert f"`{code.value}`" in doc, f"reject code {code.value} missing from PROTOCOL.md"


class TestSurrogates:
    """Regression (second review): lone surrogates crashed the encoder on echo."""

    def test_encode_lone_surrogate(self) -> None:
        frame = encode_frame({"detail": "bad \ud800"})
        assert decode_payload(frame[4:]) == {"detail": "bad \ud800"}

    def test_unknown_surrogate_field_name_is_escaped(self) -> None:
        payload = json.loads('{"type":"cancel_all","\\ud800":1}')
        with pytest.raises(MessageError) as info:
            parse_client_message(payload)
        encode_frame({"detail": info.value.reason})  # must not raise
        assert "unknown field" in info.value.reason


def test_decoder_keeps_payloads_before_a_bad_frame() -> None:
    """Regression (third review): earlier payloads in the same chunk were lost."""
    decoder = FrameDecoder()
    chunk = encode_frame({"a": 1}) + struct.pack(">I", 2) + b"[]" + encode_frame({"b": 2})
    with pytest.raises(PayloadError) as info:
        decoder.feed(chunk)
    assert info.value.decoded == [{"a": 1}]  # type: ignore[attr-defined]
    assert decoder.feed(b"") == [{"b": 2}]
