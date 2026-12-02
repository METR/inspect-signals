"""Wrappers: each takes a Writer and is a Writer."""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections import deque
from collections.abc import Sequence

from signals_io.core import Blobs, Signal, SignalsNotWritten, Writer, body_bytes, close, size_of


class Buffered:
    """Go's bufio.Writer, plus an age limit: `write` returns at once, a background task delivers.

    A batch goes to `inner` when there are `max_signals`, or `max_bytes`, or the oldest waiting
    signal is `max_age` seconds old, or someone calls `flush`. One batch at a time, so order holds.

    A batch `inner` refuses stays at the front and is tried again after `retry_after` seconds;
    `error` holds the last refusal until a batch goes through. `write` waits while more than
    `max_pending_bytes` are waiting: that wait is the only backpressure a caller feels.
    """

    def __init__(
        self,
        inner: Writer,
        *,
        max_signals: int = 100,
        max_bytes: int = 900_000,
        max_age: float = 1.0,
        max_pending_bytes: int = 64_000_000,
        retry_after: float = 1.0,
    ) -> None:
        self.inner = inner
        self.max_signals, self.max_bytes, self.max_age = max_signals, max_bytes, max_age
        self.max_pending_bytes, self.retry_after = max_pending_bytes, retry_after
        self.error: SignalsNotWritten | None = None
        self.last_rejection: SignalsNotWritten | None = None
        self.accepted = 0
        self.delivered = 0
        self.rejected = 0
        self.max_pending_seen = 0
        self._pending: deque[tuple[Signal, int, float]] = deque()
        self._pending_bytes = 0
        self._wake = asyncio.Event()
        self._progress = asyncio.Condition()
        self._flush_to = 0
        self._closing = False
        self._task: asyncio.Task[None] | None = None

    async def write(self, signals: Sequence[Signal]) -> None:
        if self._closing:
            raise SignalsNotWritten(signals, "writer is closed")
        if self._task is None:
            self._task = asyncio.create_task(self._run())
        async with self._progress:
            await self._progress.wait_for(lambda: self._pending_bytes < self.max_pending_bytes)
        now = time.monotonic()
        for signal in signals:
            size = size_of(signal)
            self._pending.append((signal, size, now))
            self._pending_bytes += size
        self.accepted += len(signals)
        self.max_pending_seen = max(self.max_pending_seen, len(self._pending))
        self._wake.set()

    async def flush(self, timeout: float | None = None) -> None:
        target = self.accepted
        rejected_before = self.rejected
        self._flush_to = max(self._flush_to, target)
        self._wake.set()
        try:
            async with asyncio.timeout(timeout):
                async with self._progress:
                    await self._progress.wait_for(lambda: self.delivered + self.rejected >= target)
        except TimeoutError:
            waiting = [signal for signal, _, _ in self._pending]
            reason = self.error.reason if self.error else f"not delivered within {timeout}s"
            raise SignalsNotWritten(waiting, reason) from self.error
        if self.rejected > rejected_before and self.last_rejection is not None:
            raise SignalsNotWritten([], self.last_rejection.reason, self.last_rejection.rejected)

    async def close(self) -> None:
        """Deliver what is waiting, then close `inner`. Gives up after one refused batch."""
        self._closing = True
        self._flush_to = self.accepted
        self._wake.set()
        if self._task is not None:
            await self._task
        await close(self.inner)
        if self._pending:
            raise SignalsNotWritten([s for s, _, _ in self._pending], self.error.reason if self.error else "closed")

    def _due(self) -> bool:
        if not self._pending:
            return False
        return (
            len(self._pending) >= self.max_signals
            or self._pending_bytes >= self.max_bytes
            or time.monotonic() - self._pending[0][2] >= self.max_age
            or self.delivered < self._flush_to
        )

    def _take(self) -> list[tuple[Signal, int, float]]:
        batch: list[tuple[Signal, int, float]] = []
        size = 0
        while self._pending and len(batch) < self.max_signals:
            if batch and size + self._pending[0][1] > self.max_bytes:
                break
            item = self._pending.popleft()
            batch.append(item)
            size += item[1]
        return batch

    async def _run(self) -> None:
        while True:
            if not self._due():
                if self._closing:
                    return
                self._wake.clear()
                wait = self.max_age if not self._pending else self.max_age - (time.monotonic() - self._pending[0][2])
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=max(wait, 0.001))
                except TimeoutError:
                    pass
                continue
            batch = self._take()
            try:
                await self.inner.write([signal for signal, _, _ in batch])
            except SignalsNotWritten as error:
                self.error = error
                again = {id(s) for s in error.unwritten}
                never = {id(s) for s in error.rejected}
                retry = [item for item in batch if id(item[0]) in again]
                self.rejected += len(never)
                if never:
                    self.last_rejection = error
                self._pending_bytes -= sum(size for s, size, _ in batch if id(s) not in again)
                self.delivered += len(batch) - len(retry) - len(never)
                self._pending.extendleft(reversed(retry))
                async with self._progress:
                    self._progress.notify_all()
                if not retry:
                    continue
                if self._closing:
                    return
                await asyncio.sleep(self.retry_after)
                continue
            self.error = None
            self.delivered += len(batch)
            self._pending_bytes -= sum(size for _, size, _ in batch)
            async with self._progress:
                self._progress.notify_all()


class Offload:
    """Takes a signal of any size; hands `inner` only signals it can carry.

    A signal bigger than `limit` has its body put in `blobs` and leaves with `dataref` and
    `datasha256` where `data` was. Everything else passes through untouched.
    """

    def __init__(self, inner: Writer, blobs: Blobs, limit: int) -> None:
        self.inner, self.blobs, self.limit = inner, blobs, limit
        self.offloaded = 0
        self.offloaded_bytes = 0

    async def write(self, signals: Sequence[Signal]) -> None:
        out: list[Signal] = []
        for signal in signals:
            if "data" in signal and size_of(signal) > self.limit:
                body = body_bytes(signal)
                digest = hashlib.sha256(body).hexdigest()
                url = await self.blobs.put(digest, body)
                signal = {k: v for k, v in signal.items() if k != "data"} | {"dataref": url, "datasha256": digest}
                self.offloaded += 1
                self.offloaded_bytes += len(body)
            out.append(signal)
        try:
            await self.inner.write(out)
        except SignalsNotWritten as error:
            # Name the caller's own objects, so a Buffered above can keep the right ones.
            again = {s["id"] for s in error.unwritten}
            never = {s["id"] for s in error.rejected}
            raise SignalsNotWritten(
                [s for s in signals if s["id"] in again], error.reason, [s for s in signals if s["id"] in never]
            ) from error

    async def flush(self, timeout: float | None = None) -> None:
        flush = getattr(self.inner, "flush", None)
        if flush is not None:
            await flush(timeout)

    async def close(self) -> None:
        await close(self.inner)


class Tee:
    """Go's io.MultiWriter: every writer gets every signal; fails if any of them fails."""

    def __init__(self, *writers: Writer) -> None:
        self.writers = writers

    async def write(self, signals: Sequence[Signal]) -> None:
        results = await asyncio.gather(*(w.write(signals) for w in self.writers), return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result

    async def close(self) -> None:
        for writer in self.writers:
            await close(writer)


class Slow:
    """For experiments: a destination that takes `delay` seconds per write, or is down."""

    def __init__(self, inner: Writer, delay: float = 0.0, down: bool = False) -> None:
        self.inner, self.delay, self.down = inner, delay, down

    async def write(self, signals: Sequence[Signal]) -> None:
        await asyncio.sleep(self.delay)
        if self.down:
            raise SignalsNotWritten(signals, "destination is down")
        await self.inner.write(signals)

    async def close(self) -> None:
        await close(self.inner)
