"""Length-prefixed JSON framing.

Each frame is a 4-byte big-endian unsigned length ``N`` followed by ``N`` bytes of UTF-8
JSON encoding a single object. ``N`` must be between 1 and ``MAX_FRAME_SIZE``.
"""

from __future__ import annotations

import asyncio
import json
import math
import struct
from typing import Any, NoReturn

HEADER = struct.Struct(">I")
HEADER_SIZE = HEADER.size
MAX_FRAME_SIZE = 64 * 1024

type JsonObject = dict[str, Any]


class FrameError(Exception):
    """The byte stream is not valid framing. The connection cannot be trusted afterwards."""


class PayloadError(Exception):
    """A frame was well formed but its payload is not a JSON object."""


def encode_frame(payload: JsonObject) -> bytes:
    """Serialize ``payload`` to a complete frame (header + body)."""
    # ensure_ascii=False: non-ASCII text is sent as UTF-8 (1-4 bytes per character) rather
    # than \uXXXX escapes (6 bytes), which keeps frames well under the size limit.
    # "backslashreplace" turns a lone surrogate (which json.loads accepts from a client and
    # which could be echoed back in an error detail) into a JSON \uXXXX escape instead of
    # raising UnicodeEncodeError. Valid text is unaffected.
    text = json.dumps(payload, separators=(",", ":"), allow_nan=False, ensure_ascii=False)
    body = text.encode("utf-8", "backslashreplace")
    if len(body) > MAX_FRAME_SIZE:
        raise FrameError(f"frame of {len(body)} bytes exceeds {MAX_FRAME_SIZE}")
    return HEADER.pack(len(body)) + body


def decode_payload(body: bytes) -> JsonObject:
    """Parse a frame body into a JSON object, rejecting non-objects and NaN/Infinity.

    The body must be UTF-8 (decoded explicitly: ``json.loads(bytes)`` would also accept
    UTF-16/32). Pathologically nested input raises ``RecursionError`` inside the parser,
    which is reported as an invalid payload like any other.
    """
    try:
        text = body.decode("utf-8")
        value = json.loads(text, parse_constant=_reject_constant, parse_float=_finite_float)
    except UnicodeDecodeError as exc:
        raise PayloadError("payload is not valid UTF-8") from exc
    except (json.JSONDecodeError, ValueError, RecursionError) as exc:
        raise PayloadError(f"invalid JSON: {str(exc)[:100]}") from exc
    if not isinstance(value, dict):
        raise PayloadError("payload must be a JSON object")
    return value


def _reject_constant(name: str) -> NoReturn:
    raise ValueError(f"{name} is not allowed")


def _finite_float(text: str) -> float:
    # "1e400" parses to inf without going through parse_constant; reject it the same way.
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"{text[:20]} is not a finite number")
    return value


def check_length(length: int) -> None:
    """Validate a decoded header length."""
    if length == 0:
        raise FrameError("empty frame")
    if length > MAX_FRAME_SIZE:
        raise FrameError(f"frame of {length} bytes exceeds {MAX_FRAME_SIZE}")


class FrameDecoder:
    """Incremental decoder for callers that receive arbitrary chunks of bytes.

    ``feed`` buffers partial frames and returns every complete payload, in order. If a
    frame's body is not a JSON object, ``PayloadError`` is raised with ``.decoded`` holding
    the payloads completed before it. The bad frame is consumed; any complete frames after
    it in the same chunk stay buffered, so call ``feed(b"")`` to collect them before waiting
    for more data.
    """

    def __init__(self) -> None:
        self._buffer = bytearray()

    def feed(self, data: bytes) -> list[JsonObject]:
        """Add bytes and return all payloads completed by them."""
        self._buffer += data
        out: list[JsonObject] = []
        while len(self._buffer) >= HEADER_SIZE:
            (length,) = HEADER.unpack_from(self._buffer)
            check_length(length)
            end = HEADER_SIZE + length
            if len(self._buffer) < end:
                break
            body = bytes(self._buffer[HEADER_SIZE:end])
            del self._buffer[:end]
            try:
                out.append(decode_payload(body))
            except PayloadError as exc:
                # The bad frame is consumed (framing is intact); hand back what decoded
                # before it so the caller loses nothing.
                exc.decoded = out  # type: ignore[attr-defined]
                raise
        return out

    @property
    def buffered(self) -> int:
        """Bytes received that do not yet form a complete frame."""
        return len(self._buffer)


async def read_frame(reader: asyncio.StreamReader) -> JsonObject | None:
    """Read one frame. Returns ``None`` on a clean EOF at a frame boundary.

    Raises ``FrameError`` for bad lengths or EOF mid-frame, and ``PayloadError`` if the body
    is not a JSON object (the stream is still in sync in that case).
    """
    try:
        header = await reader.readexactly(HEADER_SIZE)
    except asyncio.IncompleteReadError as exc:
        if not exc.partial:
            return None
        raise FrameError("connection closed mid-header") from exc
    (length,) = HEADER.unpack(header)
    check_length(length)
    try:
        body = await reader.readexactly(length)
    except asyncio.IncompleteReadError as exc:
        raise FrameError("connection closed mid-frame") from exc
    return decode_payload(body)
