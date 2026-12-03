"""What a producer hands signals to. Nothing here imports Inspect.

    Processor   emit(signal) is called where the producer cannot wait
                behind says whether a signal has gone unwritten for too long
                force_flush() returns once every signal emitted before the call is written
                shutdown()

The interface is OpenTelemetry's, with `behind` added. `BatchProcessor` is its batch processor,
a queue and one worker thread between `emit` and an exporter, with one difference: it loses
nothing it can still send. A signal whose export failed with a retriable failure stays in the
queue and is exported again until it is written. OpenTelemetry's drops it, which for telemetry
is right and for monitoring is a gap.

The worker's lifecycle is a state machine, written out in `BatchProcessor`.
"""

from __future__ import annotations

import atexit
import dataclasses
import logging
import threading
import time
from collections import deque
from typing import Protocol

import anyio

from metr_signals.exporters import Exporter, Failure, RequiredFields, open_exporter
from metr_signals.signal import Signal

logger = logging.getLogger(__name__)


class Processor(Protocol):
    def emit(self, signal: Signal) -> None:
        """Take a signal. Called where the producer cannot wait, so it never waits on the destination."""
        ...

    @property
    def behind(self) -> bool:
        """Whether a signal has gone unwritten for longer than the processor tolerates.

        A producer that must not run far ahead of its signals reads this before it goes on, and
        while it is true waits on `force_flush`. Reading it waits on nothing.
        """
        ...

    async def force_flush(self, timeout: float | None = None) -> bool:
        """Wait until every signal emitted before this call is written (or was refused).

        Returns False if that has not happened within `timeout` seconds, or cannot happen
        because the processor has shut down. With no timeout it waits for as long as it takes.
        """
        ...

    async def shutdown(self, timeout: float | None = None) -> bool:
        """Write what is left, for at most `timeout` seconds, then close the destination.

        Returns False if signals were lost: still unwritten when the time ran out.
        """
        ...


@dataclasses.dataclass(frozen=True)
class Ready:
    """The destination took the last export. What is queued is exported at once."""


@dataclasses.dataclass(frozen=True)
class Retrying:
    """The last export left retriable failures. They are at the head of the queue, and the
    worker exports the queue again at `retry_at`."""

    since: float
    retry_at: float
    reason: str


@dataclasses.dataclass(frozen=True)
class Draining:
    """`shutdown` was called. No signal is taken. The worker exports what is queued, again at
    `retry_at` after a failure, until the queue is empty or `deadline` passes."""

    deadline: float | None
    retry_at: float = 0.0


@dataclasses.dataclass(frozen=True)
class Closed:
    """The end. The worker has closed the destination and stopped, unless it is inside a call to
    the exporter that did not return by a second after the deadline. `lost` signals were emitted
    and never written: 0 unless the deadline passed or signals were emitted after shutdown began."""

    lost: int


State = Ready | Retrying | Draining | Closed


@dataclasses.dataclass(frozen=True)
class _Queued:
    number: int  # given by `emit`, lowest first: a signal exported again keeps its number
    emitted_at: float
    signal: Signal


class BatchProcessor:
    """A queue and one worker thread between `emit` and `exporter`.

    The thread is the only caller of the exporter, so an export never runs on the producer's
    event loop and never overlaps another. It wakes when a signal is emitted and when a time
    it is waiting for comes (the next retry, the shutdown deadline); nothing has to call in
    for a retry to happen.

        state      event                                next state          the worker
        Ready      a signal is emitted                  Ready               exports the queue
        Ready      an export leaves retriable failures  Retrying            waits `retry_after` seconds
                   (all of them, if the exporter raised)
        Retrying   `retry_at` comes                     Retrying or Ready   exports the queue again
        Ready,     shutdown(timeout), or the            Draining            exports what is queued,
        Retrying   interpreter exits                                        retrying as before
        Draining   the queue is empty                   Closed(lost)        closes the exporter, stops
        Draining   `deadline` passes                    Closed(lost)        the same
        Draining,  shutdown again                       no change           (the first deadline stands; a
        Closed                                                              drain with none takes this one)
        Draining,  a signal is emitted                  no change           does not take it: it is lost,
        Closed                                                              and counted in `lost`

    Every state leads to `Closed`, and `Closed` leads nowhere. `lost` counts every signal that
    was emitted and neither written nor refused: those left in the queue and those not taken.

    `behind` is true once the oldest unwritten signal was emitted more than `tolerance` seconds
    ago, whatever the state, and when signals have been lost. It is how a producer learns it
    should stop and wait; in the ordinary case it costs the producer nothing.

    Signals reach the exporter in the order they were emitted, and one that failed goes again
    ahead of everything emitted after it. Order at the destination is then the exporter's to
    keep: one that fails a signal and takes a later signal of the same batch has them out of
    order (the directory's exporter never does; the Signal Stream's can, if it answers for
    each entry).
    """

    def __init__(
        self,
        exporter: Exporter,
        tolerance: float = 5.0,
        retry_after: float = 1.0,
        log_every: float = 60.0,
        exit_seconds: float = 5.0,
    ) -> None:
        self.exporter = exporter
        self.tolerance = tolerance
        self.retry_after = retry_after
        self.log_every = log_every
        self.exit_seconds = exit_seconds
        self._state: State = Ready()
        self._queue: deque[_Queued] = deque()
        self._next = 0
        self._not_taken = 0  # emitted after shutdown began
        self._last_error = ""  # why the last export left signals unwritten, if it did
        self._warned_at = 0.0
        self._refused = 0  # since refusals were last reported
        self._last_refused = ""
        self._refusals_said_at = 0.0
        self._to_say: list[tuple[int, str]] = []  # logged once the lock is let go
        self._changed = threading.Condition()
        self._thread = threading.Thread(target=self._work, name="metr-signals", daemon=True)
        self._thread.start()
        # A program that exits without calling `shutdown` still gets what is queued written.
        atexit.register(self._at_exit)

    @property
    def state(self) -> State:
        return self._state

    @property
    def behind(self) -> bool:
        with self._changed:
            match self._state:
                case Closed(lost=lost):
                    return lost > 0
                case Ready() | Retrying() | Draining():
                    if self._not_taken:
                        return True
                    return bool(self._queue) and time.monotonic() - self._queue[0].emitted_at > self.tolerance

    def emit(self, signal: Signal) -> None:
        with self._changed:
            match self._state:
                case Ready() | Retrying():
                    self._queue.append(_Queued(self._next, time.monotonic(), signal))
                    self._next += 1
                    self._changed.notify_all()
                case Draining():
                    self._not_taken += 1
                case Closed():
                    self._not_taken += 1
                    self._state = Closed(self._lost())

    async def force_flush(self, timeout: float | None = None) -> bool:
        with self._changed:
            target = self._next
        deadline = None if timeout is None else time.monotonic() + timeout
        pause = 0.001
        while True:
            with self._changed:
                match self._state:
                    case Closed(lost=lost):
                        return lost == 0
                    case Ready() | Retrying() | Draining():
                        if self._not_taken:
                            return False
                        if not self._queue or self._queue[0].number >= target:
                            return True
            if deadline is not None and time.monotonic() >= deadline:
                return False
            # Polls, so that a wait holds no thread: every sample of a run can be waiting here at once.
            await anyio.sleep(pause)
            pause = min(2 * pause, 0.05)

    async def shutdown(self, timeout: float | None = None) -> bool:
        self._drain(timeout)
        while (closed := self._closed()) is None:
            await anyio.sleep(0.005)
        return closed.lost == 0

    def _drain(self, timeout: float | None) -> None:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._changed:
            match self._state:
                case Ready():
                    self._state = Draining(deadline)
                case Retrying(retry_at=retry_at):
                    self._state = Draining(deadline, retry_at)
                case Draining(deadline=None, retry_at=retry_at) if deadline is not None:
                    # A drain with no deadline takes the first one it is given, so it can end.
                    self._state = Draining(deadline, retry_at)
                case Draining() | Closed():
                    pass
            self._changed.notify_all()

    def _closed(self) -> Closed | None:
        """The `Closed` state once it is reached.

        The worker closes at the deadline. If it is inside an export that does not return, this
        closes without it a second later, so that a shutdown ends when it said it would.
        """
        with self._changed:
            match self._state:
                case Draining(deadline=deadline) if deadline is not None and time.monotonic() >= deadline + 1:
                    self._close()
                case Ready() | Retrying() | Draining() | Closed():
                    pass
            closed = self._state if isinstance(self._state, Closed) else None
        self._say()
        return closed

    def _at_exit(self) -> None:
        self._drain(self.exit_seconds)
        while self._closed() is None:
            time.sleep(0.005)

    def _work(self) -> None:
        try:
            while (batch := self._next_batch()) is not None:
                self._say()
                signals = [queued.signal for queued in batch]
                try:
                    failures = self.exporter.export(signals)
                except Exception as error:
                    # An exporter returns failures; one that raises has a bug. Whatever it raised,
                    # its signals are kept and sent again, as when the destination is down: no
                    # fault in an exporter may stop signals for the rest of a run.
                    if isinstance(self._state, Ready):
                        logger.error("the exporter raised; its signals are kept and sent again", exc_info=error)
                    reason = f"the exporter raised {type(error).__name__}: {error}"
                    failures = [Failure(signal, True, reason) for signal in signals]
                self._exported(batch, failures)
                self._say()
        finally:
            # The drain is over. The destination is closed before the state says `Closed`, so a
            # `shutdown` that has returned has nothing still to write.
            try:
                self.exporter.shutdown()
            finally:
                with self._changed:
                    if not isinstance(self._state, Closed):
                        self._close()
                    self._changed.notify_all()
                self._say()
                atexit.unregister(self._at_exit)

    def _next_batch(self) -> list[_Queued] | None:
        """Wait until there is something to export and it is time to. None when the worker is to stop."""
        with self._changed:
            while True:
                now = time.monotonic()
                match self._state:
                    case Ready():
                        if self._queue:
                            return list(self._queue)
                        wake_at = None
                    case Retrying(since=since, retry_at=retry_at, reason=reason):
                        if now >= retry_at:
                            if now - self._warned_at >= self.log_every:
                                self._warned_at = now
                                waited = now - since
                                self._warn(
                                    f"{len(self._queue)} signal(s) not written for {waited:.0f} seconds: {reason}"
                                )
                            return list(self._queue)
                        wake_at = retry_at
                    case Draining(deadline=deadline, retry_at=retry_at):
                        if not self._queue or (deadline is not None and now >= deadline):
                            return None
                        if now >= retry_at:
                            return list(self._queue)
                        wake_at = retry_at if deadline is None else min(retry_at, deadline)
                    case Closed():
                        return None
                self._changed.wait(None if wake_at is None else max(0.0, wake_at - now))

    def _exported(self, batch: list[_Queued], failures: list[Failure]) -> None:
        """Take what was written or refused out of the queue, and move to the next state."""
        again = {failure.signal.id: failure.reason for failure in failures if failure.retriable}
        refused = [failure for failure in failures if not failure.retriable]
        reason = next(iter(again.values()), "")
        now = time.monotonic()
        with self._changed:
            self._last_error = reason
            for _ in batch:
                self._queue.popleft()
            self._queue.extendleft(reversed([queued for queued in batch if queued.signal.id in again]))
            match self._state:
                case Ready() if again:
                    self._state = Retrying(since=now, retry_at=now + self.retry_after, reason=reason)
                    self._warned_at = now
                    self._warn(f"{len(again)} signal(s) not written, trying again: {reason}")
                case Retrying(since=since) if again:
                    self._state = Retrying(since=since, retry_at=now + self.retry_after, reason=reason)
                case Retrying(since=since):
                    self._state = Ready()
                    self._warn(f"signals are being written again, after {now - since:.0f} seconds")
                case Draining(deadline=deadline):
                    self._state = Draining(deadline, retry_at=now + self.retry_after if again else 0.0)
                case Closed():
                    # Closed while this export was still running: what it wrote is not lost.
                    self._state = Closed(self._lost())
                case Ready():
                    pass
            if refused:
                last = refused[-1]
                self._refused += len(refused)
                self._last_refused = f"{last.signal.type} {last.signal.sequence} of {last.signal.source}: {last.reason}"
            if self._refused and now - self._refusals_said_at >= self.log_every:
                # One line for every `log_every` seconds of refusals, however many signals that is.
                self._say_refusals(now)
            self._changed.notify_all()

    def _lost(self) -> int:
        return len(self._queue) + self._not_taken

    def _close(self) -> None:
        self._state = Closed(self._lost())
        if self._refused:
            self._say_refusals(time.monotonic())
        if self._state.lost:
            why = f": {self._last_error}" if self._last_error else ""
            self._to_say.append((logging.ERROR, f"{self._state.lost} signal(s) were never written and are lost{why}"))

    def _say_refusals(self, now: float) -> None:
        message = f"{self._refused} signal(s) refused and dropped, the last {self._last_refused}"
        self._to_say.append((logging.ERROR, message))
        self._refused, self._refusals_said_at = 0, now

    def _warn(self, message: str) -> None:
        self._to_say.append((logging.WARNING, message))

    def _say(self) -> None:
        with self._changed:
            said, self._to_say = self._to_say, []
        for level, message in said:
            logger.log(level, message)


def open_processor(address: str, required: RequiredFields | None = None) -> Processor:
    """The processor for an address. `required` is passed to its exporter (see `open_exporter`)."""
    return BatchProcessor(open_exporter(address, required))
