"""The Inspect hook that writes signals during a run. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import asyncio
import dataclasses
import datetime
import logging
import os
from collections.abc import Callable, Mapping, Sequence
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
    hooks,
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
    transform_event: Callable[[Event, bool], Event] | None = None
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
        # Message indexes run on across a sample's attempts, so a later attempt uses the sample's first `SampleEvents`.
        log_images = self.log_images_by_eval_id[eval_id]
        events = subscribed.events if subscribed else SampleEvents(self.signals, sample_uuid, log_images)

        def on_event(event: Event, attachments: Mapping[str, str], *, live: bool = True) -> None:
            # Inspect hands over a model call as it stores it: each long string is a reference into `attachments`.
            [resolved] = resolve_event_calls([event], attachments)
            if self.transform_event is not None:
                resolved = self.transform_event(resolved, live)
            self.export(events.signals(resolved))

        for event in sample_transcript.events:
            # Catch-up runs in this subscriber's context, not the event's originating task.
            on_event(event, sample_transcript.attachments, live=False)
        unsubscribe = sample_transcript.subscribe_store(on_event)
        self.sample_by_uuid[sample_uuid] = _Sample(events, sample_transcript, unsubscribe)


@hooks(name="signals", description="Write Inspect's events as signals when METR_SIGNALS_TO is set.")
class SignalHooks(Hooks):
    def __init__(
        self,
        exporter_factory: Callable[[], Exporter] | None = None,
        *,
        job: str | None = None,
        transform_event: Callable[[Event, bool], Event] | None = None,
    ) -> None:
        """Inject export/adaptation; the transform's second argument is False during transcript catch-up."""
        self._exporter_factory: Callable[[], Exporter] | None = exporter_factory
        self._job: str | None = job
        self._transform_event: Callable[[Event, bool], Event] | None = transform_event
        self._run_by_id: dict[str, _Run] = {}

    @override
    def enabled(self) -> bool:
        return self._exporter_factory is not None or bool(os.environ.get(TO_ENV))

    @override
    def needs_full_sample(self) -> bool:
        # The hook reads events from the transcript, so Inspect need not load a whole sample for `on_sample_end`.
        return False

    @override
    async def on_run_start(self, data: RunStart) -> None:
        job = self._job if self._job is not None else os.environ.get(JOB_ENV)
        producer = runner_producer(job, data.run_id) if job else local_producer(data.run_id)
        try:
            exporter = (
                self._exporter_factory() if self._exporter_factory is not None else open_exporter(os.environ[TO_ENV])
            )
        except NotImplementedError as error:
            logger.error("signals are not being written: %s", error)
            exporter = None
        self._run_by_id[data.run_id] = _Run(InspectSignals(producer), exporter, self._transform_event)

    @override
    async def on_run_end(self, data: RunEnd) -> None:
        run = self._run_by_id.pop(data.run_id)
        if run.exporter is not None:
            await asyncio.to_thread(run.exporter.shutdown)
        if run.failed_signal_count:
            logger.error("%d signal(s) of this run were never written", run.failed_signal_count)

    @override
    async def on_task_start(self, data: TaskStart) -> None:
        run = self._run_by_id[data.run_id]
        run.log_images_by_eval_id[data.spec.eval_id] = data.spec.config.log_images is not False
        run.export([run.signals.task_start(data)])

    @override
    async def on_task_end(self, data: TaskEnd) -> None:
        run = self._run_by_id[data.run_id]
        # Read the header from the log file. After `eval()`, `data.log.reductions` is a lazy list,
        # and reading it loads every sample on this event loop without awaiting.
        header = await read_eval_log_async(data.log.location, header_only=True)
        run.export([run.signals.task_end(dataclasses.replace(data, log=header))])

    @override
    async def on_sample_attempt_start(self, data: SampleAttemptStart) -> None:
        run = self._run_by_id[data.run_id]
        run.export([run.signals.sample_attempt_start(data, _now())])
        # By now Inspect has recorded the init span, `sample_init` and the sandbox setup.
        run.subscribe(data.eval_id, data.sample_id)

    @override
    async def on_sample_attempt_end(self, data: SampleAttemptEnd) -> None:
        run = self._run_by_id[data.run_id]
        run.sample_by_uuid[data.sample_id].unsubscribe()
        run.export([run.signals.sample_attempt_end(data, _now())])

    @override
    async def on_sample_end(self, data: SampleEnd) -> None:
        run = self._run_by_id[data.run_id]
        # Inspect calls no attempt hook for a sample whose sandbox setup fails. Export its transcript's events here.
        run.subscribe(data.eval_id, data.sample_id)
        run.sample_by_uuid.pop(data.sample_id).unsubscribe()
        if data.sample.timelines is None and transcript().timelines:
            # Under bounded transcripts Inspect hands hooks a long sample without its custom timelines.
            # The transcript still has them.
            sample = data.sample.model_copy(update={"timelines": list(transcript().timelines)})
            data = dataclasses.replace(data, sample=sample)
        run.export([run.signals.sample_end(data)])
