"""The Inspect hook that writes signals during a run. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit

METR_SIGNALS_TO   the directory to write signals to. Setting it turns the hook on.
METR_SIGNALS_JOB  the Hawk job the run belongs to. Every `source` then starts `/runner/<job>/` and every signal has `job`.
"""

from __future__ import annotations

import dataclasses
import datetime
import logging
import os
from collections.abc import Callable, Sequence
from typing import override

from inspect_ai.event import Event
from inspect_ai.hooks import (
    Hooks,
    RunEnd,
    RunStart,
    SampleAttemptEnd,
    SampleAttemptStart,
    SampleEnd,
    TaskEnd,
    TaskStart,
)
from inspect_ai.log import Transcript, read_eval_log_async, resolve_event_calls, transcript

from metr_signals.exporters import Exporter, open_exporter
from metr_signals.inspect.produce import InspectSignals, SampleEvents, local_producer, runner_producer
from metr_signals.signal import Signal

logger = logging.getLogger(__name__)

TO_ENV = "METR_SIGNALS_TO"
JOB_ENV = "METR_SIGNALS_JOB"


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


@dataclasses.dataclass
class _Run:
    signals: InspectSignals
    exporter: Exporter | None
    """None when there is no exporter for the address in METR_SIGNALS_TO."""
    failed_signal_count: int = 0


@dataclasses.dataclass
class _Sample:
    events: SampleEvents
    transcript: Transcript
    """The attempt the hook subscribed to last. Each attempt at a sample has its own transcript."""
    unsubscribe: Callable[[], None] | None = None
    """None when the hook is not subscribed to an attempt."""


class SignalHooks(Hooks):
    _run: _Run
    """Set by `on_run_start`. Inspect calls every other hook inside a run."""

    def __init__(self) -> None:
        self._samples: dict[str, _Sample] = {}
        self._log_images_by_eval_id: dict[str, bool] = {}

    @override
    def enabled(self) -> bool:
        return bool(os.environ.get(TO_ENV))

    @override
    def needs_full_sample(self) -> bool:
        # The hook reads events from the transcript, so Inspect need not load a whole sample for `on_sample_end`.
        return False

    def _export(self, signals: Sequence[Signal]) -> None:
        run = self._run
        if run.exporter is None:
            return
        failures = run.exporter.export(signals)
        if failures:
            # A failed write is logged and the run continues. Retrying and holding the run are
            # https://linear.app/metrevals/issue/PLT-1487.
            is_first_failure = run.failed_signal_count == 0
            # Increment before logging: Inspect records the log line as an event, which re-enters this method.
            run.failed_signal_count += len(failures)
            if is_first_failure:
                logger.error("signals are not being written, and the run goes on: %s", failures[0].reason)

    def _subscribe(self, eval_id: str, sample_uuid: str) -> None:
        """Export the events the sample's transcript already has, then each event as Inspect records it."""
        sample_transcript = transcript()
        sample = self._samples.get(sample_uuid)
        if sample is None:
            # One `SampleEvents` per sample, because a message keeps its index across attempts.
            log_images = self._log_images_by_eval_id.get(eval_id, True)
            events = SampleEvents(self._run.signals, sample_uuid, log_images)
            sample = self._samples[sample_uuid] = _Sample(events, sample_transcript)
        elif sample.transcript is sample_transcript:
            return
        else:
            sample.transcript = sample_transcript
        sample.events.new_attempt()

        def on_event(event: Event) -> None:
            # After the first report of a model call, Inspect replaces the call's long strings with
            # references to attachments on the transcript.
            [resolved] = resolve_event_calls([event], sample_transcript.attachments)
            self._export(sample.events.signals(resolved))

        for event in sample_transcript.events:
            on_event(event)
        sample.unsubscribe = sample_transcript.subscribe(on_event)

    def _unsubscribe(self, sample: _Sample) -> None:
        if sample.unsubscribe is not None:
            sample.unsubscribe()
            sample.unsubscribe = None
            self._export(sample.events.unfinished())

    @override
    async def on_run_start(self, data: RunStart) -> None:
        job = os.environ.get(JOB_ENV)
        producer = runner_producer(job, data.run_id) if job else local_producer(data.run_id)
        try:
            exporter = open_exporter(os.environ[TO_ENV])
        except NotImplementedError as error:
            logger.error("signals are not being written: %s", error)
            exporter = None
        self._run = _Run(InspectSignals(producer, data.run_id, data.eval_set_id), exporter)

    @override
    async def on_run_end(self, data: RunEnd) -> None:
        # A sample that the end of the run cuts short never reaches `on_sample_attempt_end`.
        for sample in self._samples.values():
            self._unsubscribe(sample)
        self._samples.clear()
        self._log_images_by_eval_id.clear()
        if self._run.exporter is not None:
            self._run.exporter.shutdown()
        if self._run.failed_signal_count:
            logger.error("%d signal(s) of this run were never written", self._run.failed_signal_count)

    @override
    async def on_task_start(self, data: TaskStart) -> None:
        self._log_images_by_eval_id[data.spec.eval_id] = data.spec.config.log_images is not False
        self._export([self._run.signals.task_start(data.spec, data.plan)])

    @override
    async def on_task_end(self, data: TaskEnd) -> None:
        self._log_images_by_eval_id.pop(data.eval_id, None)
        # Read the header from the log file. After `eval()`, `data.log.reductions` is a lazy list,
        # and reading it loads every sample on this event loop without awaiting.
        header = await read_eval_log_async(data.log.location, header_only=True)
        self._export([self._run.signals.task_end(header)])

    @override
    async def on_sample_attempt_start(self, data: SampleAttemptStart) -> None:
        signals = self._run.signals
        self._export([signals.sample_attempt_start(data.eval_id, data.sample_id, data.attempt, _now())])
        # By now Inspect has recorded the init span, `sample_init` and the sandbox setup.
        self._subscribe(data.eval_id, data.sample_id)

    @override
    async def on_sample_attempt_end(self, data: SampleAttemptEnd) -> None:
        self._unsubscribe(self._samples[data.sample_id])
        signals = self._run.signals
        self._export(
            [
                signals.sample_attempt_end(
                    data.eval_id, data.sample_id, data.attempt, data.will_retry, data.error, _now()
                )
            ]
        )

    @override
    async def on_sample_end(self, data: SampleEnd) -> None:
        # Inspect calls no attempt hook for a sample whose sandbox setup fails. Export its transcript's events here.
        self._subscribe(data.eval_id, data.sample_id)
        self._unsubscribe(self._samples.pop(data.sample_id))
        sample = data.sample
        if sample.timelines is None and transcript().timelines:
            # Under bounded transcripts Inspect hands hooks a long sample without its custom timelines.
            # The transcript still has them.
            sample = sample.model_copy(update={"timelines": list(transcript().timelines)})
        self._export([self._run.signals.sample_end(data.eval_id, data.sample_id, sample)])
