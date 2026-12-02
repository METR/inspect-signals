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
import io
import json
import logging
import threading
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator, Iterator, Sequence
from pathlib import Path
from typing import Protocol, runtime_checkable

import anyio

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
        Raises `SignalsNotWritten` naming the ones it does not have, and nothing else.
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
    """JSON Lines files in a local directory, a line per signal.

    A file is named by the time the writer started and a random token, so a directory's files
    sort in the order they were started and two writers never share a file.

    A write that fails part-way (a full disk) can leave half a line in the file. The batch is
    reported unwritten, and the next write ends that half line before it adds its own. So a file
    can hold a line that is not JSON and a signal twice; `DirectoryReader` passes over both.
    """

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        self._file: io.FileIO | None = None
        self._half_line = False

    async def write(self, signals: Sequence[Signal]) -> None:
        lines: list[bytes] = []
        taken: list[Signal] = []
        rejected: list[Signal] = []
        for signal in signals:
            try:
                lines.append(signal.to_json().encode() + b"\n")
                taken.append(signal)
            except ValueError:
                # Not JSON, or not text UTF-8 can hold. Sending it again would not help.
                rejected.append(signal)
        try:
            if self._file is None:
                self.directory.mkdir(parents=True, exist_ok=True)
                started = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
                path = self.directory / f"{started}-{uuid.uuid4().hex[:8]}.jsonl"
                # Unbuffered, so what a failed write left in the file is all there is of it.
                self._file = path.open("ab", buffering=0)
            left = memoryview((b"\n" if self._half_line else b"") + b"".join(lines))
            self._half_line = True
            while left:
                left = left[self._file.write(left) :]
            self._half_line = False
        except OSError as error:
            raise SignalsNotWritten(taken, str(error), rejected) from error
        if rejected:
            raise SignalsNotWritten([], "not JSON", rejected)

    async def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


class DirectoryReader:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    def signals(self) -> Iterator[Signal]:
        for path in sorted(self.directory.glob("*.jsonl")):
            # Within one file only: a second file is another writer's, and what it says about a
            # source the first also wrote is its own (a log converted again after it changed).
            latest: dict[str, str] = {}  # source -> the last sequence read from it
            with path.open("rb") as file:
                for line in file:
                    # A writer that was killed mid-line leaves a last line with no end, and one
                    # that ran out of disk leaves half a line it ended later. Neither is JSON
                    # (part of a JSON object never is), and neither is a signal.
                    if not line.endswith(b"\n") or not line.strip():
                        continue
                    try:
                        signal = Signal.from_json(line)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    # A writer whose write failed part-way writes the whole batch again.
                    if signal.sequence <= latest.get(signal.source, ""):
                        continue
                    latest[signal.source] = signal.sequence
                    yield signal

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
    OpenTelemetry's batch processors send. `flush` waits without holding a thread.

    If the inner writer raises anything but `SignalsNotWritten`, the thread stops, and from then
    on `put` and `flush` raise at once: the stream ends where it can be seen.
    """

    def __init__(self, inner: Writer, retry_after: float = 1.0, close_seconds: float = 5.0) -> None:
        self.inner = inner
        self.retry_after = retry_after
        self.close_seconds = close_seconds
        # Each signal with the number `put` gave it, lowest first: ones sent again keep theirs.
        self._pending: deque[tuple[int, Signal]] = deque()
        self._next = 0
        self._rejected: list[Signal] = []
        self._failure: str | None = None
        self._closing = False  # `put` refuses
        self._stop = False  # the thread is to exit
        self._stopped = False  # the thread has exited
        self._changed = threading.Condition()
        self._thread: threading.Thread | None = None

    def put(self, signals: Sequence[Signal]) -> None:
        with self._changed:
            if self._closing or self._stopped:
                reason = "the writer is closed" if self._closing else "the sending thread stopped"
                raise SignalsNotWritten(signals, reason)
            for signal in signals:
                self._pending.append((self._next, signal))
                self._next += 1
            if self._thread is None:
                self._thread = threading.Thread(target=self._send, name="metr-signals", daemon=True)
                self._thread.start()
            self._changed.notify_all()

    async def write(self, signals: Sequence[Signal]) -> None:
        self.put(signals)

    async def flush(self, timeout: float | None = None) -> None:
        with self._changed:
            target = self._next
        deadline = None if timeout is None else time.monotonic() + timeout
        pause = 0.001
        while not self._written_before(target, deadline is not None and time.monotonic() >= deadline):
            await anyio.sleep(pause)
            pause = min(2 * pause, 0.05)

    async def close(self) -> None:
        """Waits up to `close_seconds` for what is left to be written, then stops the thread."""
        with self._changed:
            self._closing = True
        try:
            await self.flush(self.close_seconds)
        finally:
            with self._changed:
                self._stop = True
                self._changed.notify_all()
            # The thread closes the inner writer on its way out. It is a daemon, so one stuck
            # in a write that never returns is left behind.
            deadline = time.monotonic() + 1
            while self._thread is not None and self._thread.is_alive() and time.monotonic() < deadline:
                await anyio.sleep(0.005)

    def _written_before(self, target: int, out_of_time: bool) -> bool:
        """Whether every signal `put` numbered below `target` has been written or rejected."""
        with self._changed:
            waiting = bool(self._pending) and self._pending[0][0] < target
            if waiting and not out_of_time and not self._stopped:
                return False
            rejected, self._rejected = self._rejected, []
            if waiting or rejected:
                unwritten = [signal for number, signal in self._pending if number < target]
                stopped = "the sending thread stopped" if self._stopped else None
                raise SignalsNotWritten(unwritten, self._failure or stopped or "not written in time", rejected)
            return True

    def _send(self) -> None:
        loop = asyncio.new_event_loop()
        try:
            while True:
                with self._changed:
                    self._changed.wait_for(lambda: bool(self._pending) or self._stop)
                    if self._stop:
                        break
                    batch = list(self._pending)
                again: set[str] = set()
                rejected: Sequence[Signal] = ()
                reason = None
                try:
                    loop.run_until_complete(self.inner.write([signal for _, signal in batch]))
                except SignalsNotWritten as error:
                    again, rejected, reason = {signal.id for signal in error.unwritten}, error.rejected, error.reason
                    logger.warning("signals not written: %s", error)
                with self._changed:
                    for _ in batch:
                        self._pending.popleft()
                    self._pending.extendleft(reversed([entry for entry in batch if entry[1].id in again]))
                    self._rejected.extend(rejected)
                    self._failure = reason
                    if again:
                        self._changed.wait_for(lambda: self._stop, self.retry_after)
            if isinstance(self.inner, Closer):
                loop.run_until_complete(self.inner.close())
        finally:
            with self._changed:
                self._stopped = True
            loop.close()


def open_writer(address: str) -> Writer:
    """The writer for an address. A local directory now; `s3://…` and a bus come with the bus."""
    if address.startswith(("s3://", "arn:", "http://", "https://")):
        raise NotImplementedError(f"no writer for {address} yet: only a local directory")
    return DirectoryWriter(address.removeprefix("file://"))


def read_signals(address: str | Path) -> list[Signal]:
    """A local directory's signals, in the order they were written."""
    return list(DirectoryReader(str(address).removeprefix("file://")).signals())
