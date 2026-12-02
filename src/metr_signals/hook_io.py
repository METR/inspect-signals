"""The package's Inspect hook, writing through a `signals_io` writer instead of a file sink.

Everything Inspect-specific (which hook fires when, how an event becomes a signal) is the
package's `SignalHooks`. This class only changes where a signal goes: `_write` collects, and
each hook method then awaits the writer.

METR_SIGNALS_TO          address: a directory, s3://bucket/prefix, an EventBridge bus ARN, http(s)://…
METR_SIGNALS_BLOBS       address for bodies too big for the writer (a directory or s3://…)
METR_SIGNALS_UNBUFFERED  "1": no buffer; each hook call returns when its signals are delivered
METR_SIGNALS_MAX_AGE     seconds a buffered signal may wait
METR_SIGNALS_SLOW        seconds every write to the destination takes (experiments)
METR_SIGNALS_DOWN        "1": the destination refuses every write (experiments)
METR_SIGNALS_STATS       file to write counts and timings to at the end of the run
METR_SIGNALS_PROFILE     AWS profile, for runs outside Hawk
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any, override

from inspect_ai.event import InfoEvent
from inspect_ai.hooks import (
    Hooks,
    RunEnd,
    SampleAttemptEnd,
    SampleAttemptStart,
    SampleEnd,
    SampleEvent,
    TaskEnd,
    TaskStart,
    hooks,
)
from metr_signals.fmt import Signal as PackageSignal
from metr_signals.hook import SignalHooks

from signals_io import Buffered, Slow, SignalsNotWritten, Writer, open_writer, size_of
from signals_io.core import close

TO_ENV = "METR_SIGNALS_TO"

# Barriers: an approver logs an info event carrying a token and waits here until this hook has
# delivered that event's signal, and so every signal the sample queued before it.
BARRIERS: dict[str, asyncio.Future[None]] = {}


def barrier(token: str) -> asyncio.Future[None]:
    return BARRIERS.setdefault(token, asyncio.get_running_loop().create_future())


@hooks(name="writers", description="Writes Inspect events as signals to METR_SIGNALS_TO.")
class WriterHooks(SignalHooks):
    def __init__(self) -> None:
        super().__init__()
        self._writer: Writer | None = None
        self._out: list[dict[str, Any]] = []
        self.stats: Counter[str] = Counter()
        self.wait_seconds: list[float] = []
        self.last_error = ""

    @override
    def enabled(self) -> bool:
        return TO_ENV in os.environ

    @override
    def _write(self, signal: PackageSignal) -> None:  # pyright: ignore[reportIncompatibleMethodOverride]
        self._out.append(signal.model_dump(mode="json", exclude_none=True))

    def _open(self) -> Writer:
        env = os.environ
        unbuffered = env.get("METR_SIGNALS_UNBUFFERED") == "1"
        max_age = float(env["METR_SIGNALS_MAX_AGE"]) if "METR_SIGNALS_MAX_AGE" in env else None
        profile = env.get("METR_SIGNALS_PROFILE")
        over = int(env.get("METR_SIGNALS_OFFLOAD_OVER", "256000"))
        blobs = env.get("METR_SIGNALS_BLOBS")
        if "METR_SIGNALS_SLOW" in env or env.get("METR_SIGNALS_DOWN") == "1":
            from_env = open_writer(env[TO_ENV], blobs=blobs, buffered=False, profile=profile, offload_over=over)
            slow = Slow(from_env, float(env.get("METR_SIGNALS_SLOW", "0")), env.get("METR_SIGNALS_DOWN") == "1")
            return slow if unbuffered else Buffered(slow, max_age=0.2 if max_age is None else max_age)
        return open_writer(
            env[TO_ENV], blobs=blobs, buffered=not unbuffered, max_age=max_age, profile=profile, offload_over=over
        )

    async def _send(self) -> None:
        out, self._out = self._out, []
        if not out:
            return
        if self._writer is None:
            self._writer = self._open()
        started = time.monotonic()
        try:
            if os.environ.get("METR_SIGNALS_SHIELD") == "1":
                # The write goes on even if Inspect cancels the hook call that started it.
                await asyncio.shield(self._writer.write(out))
            else:
                await self._writer.write(out)
            self.stats["signals_accepted"] += len(out)
            self.stats["bytes_accepted"] += sum(size_of(s) for s in out)
        except asyncio.CancelledError:
            self.stats["hook_calls_cancelled_mid_write"] += 1
            self.stats["signals_in_cancelled_calls"] += len(out)
            raise
        except SignalsNotWritten as error:
            lost = len(error.unwritten) + len(error.rejected)
            self.stats["signals_refused"] += lost
            self.stats["signals_accepted"] += len(out) - lost
            self.last_error = error.reason
        self.wait_seconds.append(time.monotonic() - started)

    @override
    async def on_task_start(self, data: TaskStart) -> None:
        await super().on_task_start(data)
        await self._send()

    @override
    async def on_task_end(self, data: TaskEnd) -> None:
        await super().on_task_end(data)
        await self._send()

    @override
    async def on_sample_attempt_start(self, data: SampleAttemptStart) -> None:
        await super().on_sample_attempt_start(data)
        await self._send()

    @override
    async def on_sample_event(self, data: SampleEvent) -> None:
        self.stats["event_hook_calls"] += 1
        await super().on_sample_event(data)
        await self._send()
        event = data.event
        if isinstance(event, InfoEvent) and isinstance(event.data, dict) and "signals_barrier" in event.data:
            waiter = barrier(str(event.data["signals_barrier"]))
            try:
                flush = getattr(self._writer, "flush", None)
                if flush is not None:
                    await flush(5.0)
                if self.last_error and not waiter.done():
                    waiter.set_exception(SignalsNotWritten([], self.last_error))
                elif not waiter.done():
                    waiter.set_result(None)
            except SignalsNotWritten as error:
                if not waiter.done():
                    waiter.set_exception(error)

    @override
    async def on_sample_attempt_end(self, data: SampleAttemptEnd) -> None:
        await super().on_sample_attempt_end(data)
        await self._send()

    @override
    async def on_sample_end(self, data: SampleEnd) -> None:
        await super().on_sample_end(data)
        await self._send()

    @override
    async def on_run_end(self, data: RunEnd) -> None:
        started = time.monotonic()
        closing_error = ""
        if self._writer is not None:
            try:
                await close(self._writer)
            except SignalsNotWritten as error:
                closing_error = error.reason
                self.stats["signals_left_at_close"] += len(error.unwritten)
        waits = sorted(self.wait_seconds)
        report = {
            **self.stats,
            "close_seconds": round(time.monotonic() - started, 3),
            "last_error": self.last_error or closing_error,
            "hook_wait_ms_median": round(waits[len(waits) // 2] * 1000, 2) if waits else None,
            "hook_wait_ms_p99": round(waits[int(len(waits) * 0.99)] * 1000, 2) if waits else None,
            "hook_wait_ms_max": round(waits[-1] * 1000, 2) if waits else None,
            **_inner_stats(self._writer),
        }
        print("SIGNALS_STATS " + json.dumps(report), file=sys.stderr, flush=True)
        if "METR_SIGNALS_STATS" in os.environ:
            Path(os.environ["METR_SIGNALS_STATS"]).write_text(json.dumps(report, indent=1))
        self._writer = None


def _inner_stats(writer: object) -> dict[str, Any]:
    out: dict[str, Any] = {}
    while writer is not None:
        name = type(writer).__name__
        for key in ("accepted", "delivered", "rejected", "max_pending_seen", "offloaded", "offloaded_bytes", "requests", "codes", "refusals", "messages"):
            if hasattr(writer, key):
                out[f"{name}.{key}"] = getattr(writer, key)
        for key in ("put_seconds", "request_seconds"):
            values = sorted(getattr(writer, key, []))
            if values:
                out[f"{name}.{key}"] = {
                    "n": len(values),
                    "median_ms": round(values[len(values) // 2] * 1000, 1),
                    "max_ms": round(values[-1] * 1000, 1),
                }
        writer = getattr(writer, "inner", None)
    return out


__all__ = ["WriterHooks", "barrier", "Hooks"]
