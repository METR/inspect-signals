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
import uuid
from collections import deque
from collections.abc import AsyncIterator, Iterator, Sequence
from pathlib import Path
from typing import IO, Protocol, runtime_checkable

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
    """Takes signals without making the caller wait; a background task hands them to `inner`.

    For a publisher that is called where it may not wait, such as a transcript subscriber. `put`
    returns at once. Signals the inner writer could not take yet are sent again; ones it rejects
    are dropped and reported by the next `flush`. Runs on asyncio.
    """

    def __init__(self, inner: Writer, retry_after: float = 1.0) -> None:
        self.inner = inner
        self.retry_after = retry_after
        self._pending: deque[Signal] = deque()
        self._accepted = 0
        self._settled = 0  # delivered or rejected
        self._progress = asyncio.Condition()
        self._wake = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._rejection: SignalsNotWritten | None = None
        self._failure: str | None = None

    def put(self, signals: Sequence[Signal]) -> None:
        self._pending.extend(signals)
        self._accepted += len(signals)
        if self._task is None:
            self._task = asyncio.get_running_loop().create_task(self._run())
        self._wake.set()

    async def write(self, signals: Sequence[Signal]) -> None:
        self.put(signals)

    async def flush(self, timeout: float | None = None) -> None:
        target = self._accepted
        try:
            async with asyncio.timeout(timeout), self._progress:
                await self._progress.wait_for(lambda: self._settled >= target)
        except TimeoutError:
            raise SignalsNotWritten(list(self._pending), self._failure or f"not delivered in {timeout} s") from None
        if self._rejection is not None:
            rejection, self._rejection = self._rejection, None
            raise SignalsNotWritten([], rejection.reason, rejection.rejected)

    async def close(self) -> None:
        try:
            await self.flush(timeout=5 * self.retry_after)
        finally:
            if self._task is not None:
                self._task.cancel()
                self._task = None
            if isinstance(self.inner, Closer):
                await self.inner.close()

    async def _run(self) -> None:
        while True:
            await self._wake.wait()
            self._wake.clear()
            while self._pending:
                batch = list(self._pending)
                try:
                    await self.inner.write(batch)
                    unwritten: list[Signal] = []
                except SignalsNotWritten as error:
                    unwritten = error.unwritten
                    self._failure = error.reason
                    if error.rejected:
                        self._rejection = error
                    logger.warning("signals not written: %s", error)
                for _ in batch:
                    self._pending.popleft()
                self._pending.extendleft(reversed(unwritten))
                async with self._progress:
                    self._settled += len(batch) - len(unwritten)
                    self._progress.notify_all()
                if unwritten:
                    await asyncio.sleep(self.retry_after)


def open_writer(address: str) -> Writer:
    """The writer for an address. A local directory now; `s3://…` and a bus come with the bus."""
    if address.startswith(("s3://", "arn:", "http://", "https://")):
        raise NotImplementedError(f"no writer for {address} yet: only a local directory")
    return DirectoryWriter(address.removeprefix("file://"))


def read_signals(address: str | Path) -> list[Signal]:
    """A local directory's signals, in the order they were written."""
    return list(DirectoryReader(str(address).removeprefix("file://")).signals())
