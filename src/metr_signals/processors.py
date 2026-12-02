"""What a publisher hands signals to. Nothing here imports Inspect.

    Processor   emit(signal) is called where the publisher cannot wait
                force_flush() returns once every signal emitted before the call is written
                shutdown()

The interface is OpenTelemetry's, with one difference in what stands behind it: a processor here
loses nothing it can still send. A signal whose export failed with a retriable failure is kept
and exported again until it is written. OpenTelemetry's processors drop it, which for telemetry
is right and for monitoring is a gap.

This module ships `SimpleProcessor`, which exports inside `emit`. A network destination needs a
queue and a thread between `emit` and `export` (OpenTelemetry's batch processor); that one
comes with the bus.
"""

from __future__ import annotations

import logging
import time
from typing import Protocol

import anyio

from metr_signals.exporters import Exporter, open_exporter
from metr_signals.signal import Signal

logger = logging.getLogger(__name__)


class Processor(Protocol):
    def emit(self, signal: Signal) -> None:
        """Take a signal. Called where the publisher cannot wait, so it never waits on a slow destination."""
        ...

    async def force_flush(self, timeout: float | None = None) -> bool:
        """Wait until every signal emitted before this call is written (or was refused).

        Returns False if that has not happened within `timeout` seconds. With no timeout it
        waits for as long as it takes.
        """
        ...

    async def shutdown(self, timeout: float | None = None) -> bool:
        """`force_flush`, then close the destination. False if signals were still unwritten and are lost."""
        ...


class SimpleProcessor:
    """Exports inside `emit`: for a destination as quick as a local file.

    When an export fails with a retriable failure, the signal stays here, ahead of every signal
    emitted after it. The lot is exported again by the next `emit` that comes `retry_after`
    seconds or more after the failure, and once every `retry_after` seconds by a `force_flush`
    that is waiting. Nothing here runs on its own, so with no signal emitted and no
    `force_flush` waiting, nothing is exported again. A signal the destination refuses is dropped.

    `force_flush` and `shutdown` do the logging, never `emit`: a warning when signals start
    going unwritten and every `log_every` seconds while they are (how many, for how long, the
    destination's last error), one when they are written again, and an error for refusals.
    Under Inspect `emit` runs inside the function Inspect calls with each event, and a warning
    logged there becomes an event Inspect does not report to that function.
    """

    def __init__(self, exporter: Exporter, retry_after: float = 1.0, log_every: float = 60.0) -> None:
        self.exporter = exporter
        self.retry_after = retry_after
        self.log_every = log_every
        self._unwritten: list[Signal] = []  # in the order emitted
        self._failed_at = 0.0  # when an export last failed
        self._failing_since: float | None = None
        self._warned_at: float | None = None
        self._refused = 0  # since refusals were last reported
        self._last_refusal = ""
        self._refusals_said_at: float | None = None
        self._to_say: list[tuple[int, str]] = []

    def emit(self, signal: Signal) -> None:
        self._unwritten.append(signal)
        if len(self._unwritten) == 1 or time.monotonic() - self._failed_at >= self.retry_after:
            self._export()

    async def force_flush(self, timeout: float | None = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            self._say()
            if not self._unwritten:
                return True
            now = time.monotonic()
            again_at = self._failed_at + self.retry_after
            if now >= again_at:
                self._export()
            elif deadline is not None and now >= deadline:
                return False
            else:
                await anyio.sleep(min(again_at, deadline or again_at) - now)

    async def shutdown(self, timeout: float | None = None) -> bool:
        written = await self.force_flush(timeout)
        if not written:
            logger.error("%d signal(s) were still unwritten at shutdown and are lost", len(self._unwritten))
        self.exporter.shutdown()
        return written

    def _export(self) -> None:
        failures = self.exporter.export(self._unwritten)
        again = {failure.signal.id: failure.reason for failure in failures if failure.retriable}
        refused = [failure for failure in failures if not failure.retriable]
        self._unwritten = [signal for signal in self._unwritten if signal.id in again]
        now = time.monotonic()

        if again:
            self._failed_at = now
            if self._failing_since is None:
                self._failing_since, self._warned_at = now, None
            if self._warned_at is None or now - self._warned_at >= self.log_every:
                self._warned_at = now
                waited, reason = now - self._failing_since, next(iter(again.values()))
                self._to_say.append(
                    (logging.WARNING, f"{len(again)} signal(s) not written for {waited:.0f} seconds: {reason}")
                )
        elif self._failing_since is not None:
            waited, self._failing_since = now - self._failing_since, None
            self._to_say.append((logging.WARNING, f"signals are being written again, after {waited:.0f} seconds"))

        if refused:
            last = refused[-1]
            self._refused += len(refused)
            self._last_refusal = f"{last.signal.type} {last.signal.sequence} of {last.signal.source}: {last.reason}"

    def _say(self) -> None:
        said, self._to_say = self._to_say, []
        now = time.monotonic()
        # Refusals are reported no more than once in `log_every` seconds. Under Inspect the
        # report is itself an event, so its signal comes here; a destination that refuses
        # every signal would otherwise have each report cause the next.
        if self._refused and (self._refusals_said_at is None or now - self._refusals_said_at >= self.log_every):
            said.append(
                (logging.ERROR, f"{self._refused} signal(s) refused and dropped, the last {self._last_refusal}")
            )
            self._refused, self._refusals_said_at = 0, now
        for level, message in said:
            logger.log(level, message)


def open_processor(address: str) -> Processor:
    """The processor for an address. A local directory is quick enough to export inside `emit`."""
    return SimpleProcessor(open_exporter(address))
