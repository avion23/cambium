"""Nuntius IPC: NDJSON framing + message helpers (M1).

Transport is JSON-Lines over stdio (one JSON object per ``\\n``-terminated
line, UTF-8). This module is the framing layer only: it carries bytes and
never interprets message payloads (architecture §4, §8.2).

Framing rules implemented here (docs/architecture/architecture.md §5.1):
- Partial lines are buffered across reads; a message boundary is the newline.
- Blank and whitespace-only lines are skipped.
- Lines that are not a single JSON object are logged and skipped; the stream
  is not corrupted (arch §5.1.4).
- A line longer than ``MAX_LINE_BYTES`` raises ``MessageTooLong`` after the
  receiver resyncs to the next newline (draft §1.4).
- A partial line at EOF is discarded; the receiver returns ``None`` (draft
  §1.3). EOF is never a protocol message.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any, Protocol

from .jsonutil import reject_duplicate_keys, reject_json_constant

logger = logging.getLogger(__name__)

MAX_LINE_BYTES = 1_048_576  # 1 MiB line cap; enforced before admission.


class MessageTooLong(ValueError):
    """A wire line exceeded the line-length cap before its terminating newline.

    Raised only after the reader has consumed the remainder of the oversized
    line (resynced to the next newline), so the stream stays usable.
    """

    def __init__(self, length: int) -> None:
        super().__init__(f"line exceeds the message length cap ({length} bytes)")
        self.length = length


class _FrameWriter(Protocol):
    def write(self, frame: bytes, /) -> None: ...


def make_request_id(prefix: str = "req") -> str:
    """Return a globally unique request id: ``<prefix>-<uuid4 hex>``."""
    return f"{prefix}-{uuid.uuid4().hex}"


def encode_message(msg: dict[str, Any]) -> bytes | None:
    """Encode ``msg`` as one newline-terminated JSON line (``MAX_LINE_BYTES``-checked).

    Returns ``None`` when the encoded frame would exceed ``MAX_LINE_BYTES``
    so callers can pre-check the return before queueing and raise
    :class:`MessageTooLong` (or otherwise handle it) themselves.
    """
    content = json.dumps(msg, allow_nan=False, ensure_ascii=False).encode("utf-8")
    if len(content) + 1 > MAX_LINE_BYTES:
        return None
    return content + b"\n"


def write_frame(writer: _FrameWriter, frame: bytes) -> None:
    """Queue one pre-encoded newline-terminated wire frame on ``writer``."""
    writer.write(frame)


def write_message(writer: _FrameWriter, msg: dict[str, Any]) -> None:
    """Encode ``msg`` as one newline-terminated JSON line and queue it.

    The caller is responsible for draining the writer (``await
    writer.drain()``) so the message is actually flushed to the pipe.
    Raises :class:`MessageTooLong` when the encoded frame would exceed
    ``MAX_LINE_BYTES``; the caller must handle the oversized message instead
    of letting an over-cap frame on the wire force the receiver to resync.
    """
    content = json.dumps(msg, allow_nan=False, ensure_ascii=False).encode("utf-8")
    if len(content) + 1 > MAX_LINE_BYTES:
        raise MessageTooLong(len(content) + 1)
    write_frame(writer, content + b"\n")


async def _read_line(reader: asyncio.StreamReader, limit: int) -> bytes | None:
    """Read a newline-terminated frame without changing the reader's limit.

    A StreamReader limit overrun identifies bytes before the next newline,
    not necessarily a protocol violation. Accumulate those bytes only while
    within the wire cap; after crossing it, discard in bounded chunks until
    the newline or EOF. Never consume bytes belonging to the next frame.
    """
    prefix = bytearray()
    rejected_length: int | None = None
    while True:
        try:
            tail = await reader.readuntil(b"\n")
        except asyncio.LimitOverrunError as exc:
            remaining = exc.consumed
            if rejected_length is None and len(prefix) + remaining > limit:
                rejected_length = len(prefix) + remaining
                prefix.clear()
            while remaining:
                chunk = await reader.readexactly(min(remaining, 64 * 1024))
                remaining -= len(chunk)
                if rejected_length is None:
                    prefix.extend(chunk)
            continue
        except asyncio.IncompleteReadError as exc:
            if rejected_length is not None:
                raise MessageTooLong(rejected_length) from exc
            length = len(prefix) + len(exc.partial)
            if length > limit:
                raise MessageTooLong(length) from exc
            return None

        if rejected_length is not None:
            raise MessageTooLong(rejected_length)
        length = len(prefix) + len(tail)
        if length > limit:
            # Keep the prior diagnostic convention: an overrun before the
            # delimiter reports content bytes; a delimiter at the cap
            # reports the full (one-byte-too-long) frame.
            raise MessageTooLong(length - 1 if length > limit + 1 else length)
        return bytes(prefix) + tail if prefix else tail


async def read_message(
    reader: asyncio.StreamReader, *, limit: int = MAX_LINE_BYTES
) -> dict[str, Any] | None:
    """Read the next protocol message from the NDJSON stream.

    Buffers partial lines across reads. Blank lines and lines that are not a
    single JSON object are logged and skipped (arch §5.1.4). Returns ``None``
    at EOF (a partial line at EOF is discarded per draft §1.3). Raises
    ``MessageTooLong`` when a line exceeds ``limit`` bytes, after resyncing to
    the next newline.
    """
    while True:
        line = await _read_line(reader, limit)
        if line is None:
            return None
        content = line[:-1]
        if not content.strip():
            continue
        try:
            msg = json.loads(
                content.decode("utf-8"),
                parse_constant=reject_json_constant(
                    lambda _value: ValueError("wire line contains non-standard JSON constant")
                ),
                object_pairs_hook=reject_duplicate_keys(
                    lambda k: ValueError(f"duplicate wire key: {k!r}")
                ),
            )
        except (ValueError, RecursionError):
            logger.debug("skipping unparseable line")
            continue
        if not isinstance(msg, dict):
            logger.debug("skipping non-object JSON line")
            continue
        return msg
