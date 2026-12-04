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


@dataclasses.dataclass(frozen=True)
class _Sample:
    events: SampleEvents
    transcript: Transcript
    """The attempt the hook subscribed to last. Each attempt at a sample has its own transcript."""
    unsubscribe: Callable[[], None]
    """Ends that subscription. Inspect allows calling it more than once."""


@dataclasses.dataclass
class _Run:
    signals: InspectSignals
    exporter: Exporter | None
    """None when there is no exporter for the address in METR_SIGNALS_TO."""
    failed_signal_count: int = 0
    sample_by_uuid: dict[str, _Sample] = dataclasses.field(default_factory=dict[str, _Sample])
    log_images_by_eval_id: dict[str, bool] = dataclasses.field(default_factory=dict[str, bool])

    def export(self, signals: Sequence[Signal]) -> None:
        if self.exporter is None:
            return
        failures = self.exporter.export(signals)
        if failures:
            # A failed write is logged and the run continues. Retrying and holding the run are
            # https://linear.app/metrevals/issue/PLT-1487.
            is_first_failure = self.failed_signal_count == 0
            # Increment before logging: Inspect records the log line as an event, which re-enters this method.
            self.failed_signal_count += len(failures)
            if is_first_failure:
                logger.error("signals are not being written, and the run goes on: %s", failures[0].reason)

    def subscribe(self, eval_id: str, sample_uuid: str) -> None:
        """Export the events the sample's transcript already has, then each event as Inspect records it."""
        sample_transcript = transcript()
        subscribed = self.sample_by_uuid.get(sample_uuid)
        if subscribed is not None and subscribed.transcript is sample_transcript:
            return
        # A message keeps its index across attempts, so a later attempt uses the sample's first `SampleEvents`.
        log_images = self.log_images_by_eval_id[eval_id]
        events = subscribed.events if subscribed else SampleEvents(self.signals, sample_uuid, log_images)

        def on_event(event: Event) -> None:
            # After the first report of a model call, Inspect replaces the call's long strings with
            # references to attachments on the transcript.
            [resolved] = resolve_event_calls([event], sample_transcript.attachments)
            self.export(events.signals(resolved))

        for event in sample_transcript.events:
            on_event(event)
        self.sample_by_uuid[sample_uuid] = _Sample(events, sample_transcript, sample_transcript.subscribe(on_event))


class SignalHooks(Hooks):
    def __init__(self) -> None:
        self._run_by_id: dict[str, _Run] = {}

    @override
    def enabled(self) -> bool:
        return bool(os.environ.get(TO_ENV))

    @override
    def needs_full_sample(self) -> bool:
        # The hook reads events from the transcript, so Inspect need not load a whole sample for `on_sample_end`.
        return False

    @override
    async def on_run_start(self, data: RunStart) -> None:
        job = os.environ.get(JOB_ENV)
        producer = runner_producer(job, data.run_id) if job else local_producer(data.run_id)
        try:
            exporter = open_exporter(os.environ[TO_ENV])
        except NotImplementedError as error:
            logger.error("signals are not being written: %s", error)
            exporter = None
        self._run_by_id[data.run_id] = _Run(InspectSignals(producer, data.run_id, data.eval_set_id), exporter)

    @override
    async def on_run_end(self, data: RunEnd) -> None:
        run = self._run_by_id.pop(data.run_id)
        # A sample that the end of the run cuts short never reaches `on_sample_attempt_end`.
        for sample in run.sample_by_uuid.values():
            sample.unsubscribe()
        if run.exporter is not None:
            run.exporter.shutdown()
        if run.failed_signal_count:
            logger.error("%d signal(s) of this run were never written", run.failed_signal_count)

    @override
    async def on_task_start(self, data: TaskStart) -> None:
        run = self._run_by_id[data.run_id]
        run.log_images_by_eval_id[data.spec.eval_id] = data.spec.config.log_images is not False
        run.export([run.signals.task_start(data.spec, data.plan)])

    @override
    async def on_task_end(self, data: TaskEnd) -> None:
        run = self._run_by_id[data.run_id]
        # Read the header from the log file. After `eval()`, `data.log.reductions` is a lazy list,
        # and reading it loads every sample on this event loop without awaiting.
        header = await read_eval_log_async(data.log.location, header_only=True)
        run.export([run.signals.task_end(header)])

    @override
    async def on_sample_attempt_start(self, data: SampleAttemptStart) -> None:
        run = self._run_by_id[data.run_id]
        run.export([run.signals.sample_attempt_start(data.eval_id, data.sample_id, data.attempt, _now())])
        # By now Inspect has recorded the init span, `sample_init` and the sandbox setup.
        run.subscribe(data.eval_id, data.sample_id)

    @override
    async def on_sample_attempt_end(self, data: SampleAttemptEnd) -> None:
        run = self._run_by_id[data.run_id]
        run.sample_by_uuid[data.sample_id].unsubscribe()
        attempt_end = run.signals.sample_attempt_end(
            data.eval_id, data.sample_id, data.attempt, data.will_retry, data.error, _now()
        )
        run.export([attempt_end])

    @override
    async def on_sample_end(self, data: SampleEnd) -> None:
        run = self._run_by_id[data.run_id]
        # Inspect calls no attempt hook for a sample whose sandbox setup fails. Export its transcript's events here.
        run.subscribe(data.eval_id, data.sample_id)
        run.sample_by_uuid.pop(data.sample_id).unsubscribe()
        sample = data.sample
        if sample.timelines is None and transcript().timelines:
            # Under bounded transcripts Inspect hands hooks a long sample without its custom timelines.
            # The transcript still has them.
            sample = sample.model_copy(update={"timelines": list(transcript().timelines)})
        run.export([run.signals.sample_end(data.eval_id, data.sample_id, sample)])
