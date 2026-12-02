"""The interfaces. Nothing here, or anywhere in `signals_io`, imports Inspect.

Modelled on Go's io package: one small interface per ability, and everything else is a
wrapper that takes one of them and returns one of them.

    Go                          here
    io.Writer                   Writer        write(signals) returns when the destination has them
    bufio.Writer + Flush        Buffered      write() returns at once; flush() waits for delivery
    io.Closer                   Closer
    io.MultiWriter              Tee
    gzip.NewWriter(w)           Offload       changes what is written on the way through
    net.Dial(address)           dial(address)
    json.NewEncoder(w)          encode.*      bytes for one transport
    io.Reader / bufio.Scanner   Reader
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Sequence
from typing import Any, Protocol, runtime_checkable

# A signal on its way out: the CloudEvents JSON object, keys and `data` together.
Signal = dict[str, Any]


class SignalsNotWritten(Exception):
    """The destination does not have some of the signals.

    `unwritten` may go through if sent again (the destination was down, or throttled).
    `rejected` never will as they are (the destination refused their content, or the sender's
    right to send them). Go draws the same line with net.Error's Temporary.
    """

    def __init__(self, unwritten: Sequence[Signal], reason: str, rejected: Sequence[Signal] = ()) -> None:
        super().__init__(f"{len(unwritten)} signal(s) not written, {len(rejected)} rejected: {reason}")
        self.unwritten = list(unwritten)
        self.rejected = list(rejected)
        self.reason = reason


@runtime_checkable
class Writer(Protocol):
    async def write(self, signals: Sequence[Signal]) -> None:
        """Hand over signals, in order.

        Returns once this writer's destination has every one of them. What "has" means is the
        writer's to say (a file: the operating system; S3: the object exists; EventBridge: the
        bus answered PUBLISHED). Raises `SignalsNotWritten` naming the ones it does not have.
        """
        ...


@runtime_checkable
class Flusher(Protocol):
    async def flush(self, timeout: float | None = None) -> None:
        """Return once everything accepted before this call is at the destination.

        Raises `SignalsNotWritten` if that has not happened within `timeout` seconds.
        """
        ...


@runtime_checkable
class Closer(Protocol):
    async def close(self) -> None: ...


@runtime_checkable
class Limited(Protocol):
    max_signal_bytes: int
    """The largest signal this writer can take, measured by `size_of`."""


class Blobs(Protocol):
    """Where a body goes when it is too big for a writer. Keyed by content, so a put can repeat."""

    async def put(self, sha256: str, body: bytes) -> str:
        """Store `body`; return the URL a reader fetches it from."""
        ...

    async def get(self, url: str) -> bytes: ...


class Reader(Protocol):
    def read(self) -> AsyncIterator[Signal]:
        """Every signal at the source, in the order it was written."""
        ...


def body_bytes(signal: Signal) -> bytes:
    return json.dumps(signal.get("data"), separators=(",", ":"), ensure_ascii=False).encode()


def size_of(signal: Signal) -> int:
    """Bytes of the body plus every key and value around it: what EventBridge counts."""
    keys = sum(len(k.encode()) + len(str(v).encode()) for k, v in signal.items() if k != "data")
    return keys + (len(body_bytes(signal)) if "data" in signal else 0)


async def close(writer: object) -> None:
    if isinstance(writer, Closer):
        await writer.close()
