"""Where signals go. Nothing here imports Inspect.

One small interface per ability, and wrappers that take a writer and are a writer:

    Writer     write(signals) returns when the destination has them
    Flusher    flush() returns when everything written so far is there
    Closer     close()
    Limited    max_signal_bytes, for a destination that limits a signal's size
    Reader     read() gives a destination's signals back in the order they were written

This module ships the writer and reader for a local directory, and `Buffered`, the hand-off a
publisher needs when it cannot wait for a write. Writers for S3 and EventBridge, size and age
limits on `Buffered`, and the wrapper that moves an oversized body to storage come with the bus.
"""

from __future__ import annotations

import asyncio
import datetime
import logging
import threading
import uuid
from collections import deque
from collections.abc import AsyncIterator, Iterator, Sequence
from pathlib import Path
from typing import IO, Protocol, runtime_checkable

import anyio.to_thread

from metr_signals.signal import Signal

logger = logging.getLogger(__name__)


class SignalsNotWritten(Exception):
    """The destination does not have some of the signals.

    `unwritten` may go through if sent again (the destination was down, or throttling).
    `rejected` never will as they are (it refused their content, or the sender).
    """

    def __init__(self, unwritten: Sequence[Signal], reason: str, rejected: Sequence[Signal] = ()) -> None:
        super().__init__(f"{len(unwritten)} signal(s) not written, {len(rejected)} rejected: {reason}")
        self.unwritten = list(unwritten)
        self.rejected = list(rejected)
        self.reason = reason


@runtime_checkable
class Writer(Protocol):
    async def write(self, signals: Sequence[Signal]) -> None:
        """Hand over signals, in order. Returns once the destination has every one of them.

        What "has" means is the writer's to say (a file: the operating system has the bytes).
        Raises `SignalsNotWritten` naming the ones it does not have.
        """
        ...


@runtime_checkable
class Flusher(Protocol):
    async def flush(self, timeout: float | None = None) -> None:
        """Return once everything written before this call is at the destination.

        Raises `SignalsNotWritten` if that has not happened within `timeout` seconds.
        """
        ...


@runtime_checkable
class Closer(Protocol):
    async def close(self) -> None: ...


@runtime_checkable
class Limited(Protocol):
    max_signal_bytes: int


class Reader(Protocol):
    def read(self) -> AsyncIterator[Signal]:
        """Every signal at the source, in the order it was written."""
        ...


class DirectoryWriter:
    """JSON Lines files in a local directory, one file per writer, a line per signal.

    A file is named by the time the writer started and a random token, so a directory's files
    sort in the order they were started and two writers never share a file.
    """

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        self._file: IO[str] | None = None

    async def write(self, signals: Sequence[Signal]) -> None:
        try:
            if self._file is None:
                self.directory.mkdir(parents=True, exist_ok=True)
                started = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
                self._file = (self.directory / f"{started}-{uuid.uuid4().hex[:8]}.jsonl").open("a")
            self._file.write("".join(signal.to_json() + "\n" for signal in signals))
            self._file.flush()
        except OSError as error:
            raise SignalsNotWritten(signals, str(error)) from error

    async def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


class DirectoryReader:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    def signals(self) -> Iterator[Signal]:
        for path in sorted(self.directory.glob("*.jsonl")):
            with path.open() as file:
                for line in file:
                    # A writer killed mid-line leaves a last line with no newline: not a signal.
                    if line.endswith("\n"):
                        yield Signal.from_json(line)

    async def read(self) -> AsyncIterator[Signal]:
        for signal in self.signals():
            yield signal


class Buffered:
    """Takes signals without making the caller wait; a thread of its own hands them to `inner`.

    For a publisher that is called where it may not wait, such as a transcript subscriber. `put`
    returns at once. Signals the inner writer could not take yet are sent again; ones it rejects
    are dropped and reported by the next `flush`.

    The inner writer runs on the thread's own asyncio loop, whatever the caller runs on, so the
    caller's loop never waits on a destination and may be asyncio or trio. This is how
    OpenTelemetry's batch processors send.
    """

    def __init__(self, inner: Writer, retry_after: float = 1.0, close_seconds: float = 5.0) -> None:
        self.inner = inner
        self.retry_after = retry_after
        self.close_seconds = close_seconds
        self._pending: deque[Signal] = deque()
        self._accepted = 0
        self._settled = 0  # written or rejected
        self._rejected: list[Signal] = []
        self._failure: str | None = None
        self._closing = False
        self._changed = threading.Condition()
        self._thread: threading.Thread | None = None

    def put(self, signals: Sequence[Signal]) -> None:
        with self._changed:
            if self._closing:
                raise SignalsNotWritten(signals, "the writer is closed")
            self._pending.extend(signals)
            self._accepted += len(signals)
            if self._thread is None:
                self._thread = threading.Thread(target=self._send, name="metr-signals", daemon=True)
                self._thread.start()
            self._changed.notify_all()

    async def write(self, signals: Sequence[Signal]) -> None:
        self.put(signals)

    async def flush(self, timeout: float | None = None) -> None:
        await anyio.to_thread.run_sync(self._wait, timeout, abandon_on_cancel=True)

    async def close(self) -> None:
        """Waits up to `close_seconds` for what is left to be written, then stops the thread."""
        try:
            await self.flush(self.close_seconds)
        finally:
            with self._changed:
                self._closing = True
                self._changed.notify_all()
            if self._thread is not None:
                await anyio.to_thread.run_sync(self._thread.join)

    def _wait(self, timeout: float | None) -> None:
        with self._changed:
            target = self._accepted
            arrived = self._changed.wait_for(lambda: self._settled >= target, timeout)
            rejected, self._rejected = self._rejected, []
            if not arrived:
                reason = self._failure or f"not written within {timeout} s"
                raise SignalsNotWritten(list(self._pending), reason, rejected)
            if rejected:
                raise SignalsNotWritten([], self._failure or "rejected", rejected)

    def _send(self) -> None:
        loop = asyncio.new_event_loop()
        try:
            while True:
                with self._changed:
                    self._changed.wait_for(lambda: bool(self._pending) or self._closing)
                    if self._closing:
                        break
                    batch = list(self._pending)
                unwritten: Sequence[Signal] = ()
                rejected: Sequence[Signal] = ()
                reason = None
                try:
                    loop.run_until_complete(self.inner.write(batch))
                except SignalsNotWritten as error:
                    unwritten, rejected, reason = error.unwritten, error.rejected, error.reason
                    logger.warning("signals not written: %s", error)
                with self._changed:
                    for _ in batch:
                        self._pending.popleft()
                    self._pending.extendleft(reversed(unwritten))
                    self._settled += len(batch) - len(unwritten)
                    self._rejected.extend(rejected)
                    self._failure = reason
                    self._changed.notify_all()
                    if unwritten:
                        self._changed.wait_for(lambda: self._closing, self.retry_after)
            if isinstance(self.inner, Closer):
                loop.run_until_complete(self.inner.close())
        finally:
            loop.close()


def open_writer(address: str) -> Writer:
    """The writer for an address. A local directory now; `s3://…` and a bus come with the bus."""
    if address.startswith(("s3://", "arn:", "http://", "https://")):
        raise NotImplementedError(f"no writer for {address} yet: only a local directory")
    return DirectoryWriter(address.removeprefix("file://"))


def read_signals(address: str | Path) -> list[Signal]:
    """A local directory's signals, in the order they were written."""
    return list(DirectoryReader(str(address).removeprefix("file://")).signals())
