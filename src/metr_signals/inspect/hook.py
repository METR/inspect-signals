"""The Inspect hook that writes signals during a run. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import os
from collections.abc import Callable, Mapping, Sequence
from typing import override

from inspect_ai import hooks
from inspect_ai.event import Event
from inspect_ai.log import Transcript, read_eval_log_async, transcript

from metr_signals.exporters import Exporter, open_exporter
from metr_signals.inspect._inspect_names import resolve_event_calls, subscribe_store
from metr_signals.inspect.produce import InspectSignals, SampleEvents
from metr_signals.signal import Producer, Signal

logger = logging.getLogger(__name__)

TO_ENV = "METR_SIGNALS_TO"
JOB_ENV = "METR_SIGNALS_JOB"


@dataclasses.dataclass(frozen=True)
class _Sample:
    events: SampleEvents
    transcript: Transcript
    """The attempt the hook subscribed to last. Each attempt at a sample has its own transcript."""
    unsubscribe: Callable[[], None]
    """Ends that subscription. Inspect allows calling it more than once."""


@dataclasses.dataclass
class _Run:
    producer: Producer
    exporter: Exporter | None
    """None when there is no exporter for the address in METR_SIGNALS_TO."""
    transform_event: Callable[[Event, bool], Event] | None = None
    failed_signal_count: int = 0
    sample_by_uuid: dict[str, _Sample] = dataclasses.field(default_factory=dict[str, _Sample])
    signals: dict[str, InspectSignals] = dataclasses.field(default_factory=dict[str, InspectSignals])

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
        events = subscribed.events if subscribed else SampleEvents(self.signals[eval_id], sample_uuid)

        def on_event(event: Event, attachments: Mapping[str, str], *, live: bool = True) -> None:
            # Inspect hands over a model call as it stores it: each long string is a reference into `attachments`.
            [resolved] = resolve_event_calls([event], attachments)
            if self.transform_event is not None:
                resolved = self.transform_event(resolved, live)
            self.export(events.signals(resolved))

        for event in sample_transcript.events:
            # Catch-up runs in this subscriber's context, not the event's originating task.
            on_event(event, sample_transcript.attachments, live=False)
        unsubscribe = subscribe_store(sample_transcript, on_event)
        self.sample_by_uuid[sample_uuid] = _Sample(events, sample_transcript, unsubscribe)


@hooks.hooks(name="signals", description="Write Inspect's events as signals when METR_SIGNALS_TO is set.")
class SignalHooks(hooks.Hooks):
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
    async def on_run_start(self, data: hooks.RunStart) -> None:
        job = self._job if self._job is not None else os.environ.get(JOB_ENV)
        prefix = f"/runner/{job}" if job else "/inspect"
        producer = Producer(f"{prefix}/{data.run_id}", job or None)
        try:
            exporter = (
                self._exporter_factory() if self._exporter_factory is not None else open_exporter(os.environ[TO_ENV])
            )
        except NotImplementedError as error:
            logger.error("signals are not being written: %s", error)
            exporter = None
        self._run_by_id[data.run_id] = _Run(producer, exporter, self._transform_event)

    @override
    async def on_run_end(self, data: hooks.RunEnd) -> None:
        run = self._run_by_id.pop(data.run_id)
        if run.exporter is not None:
            await asyncio.to_thread(run.exporter.shutdown)
        if run.failed_signal_count:
            logger.error("%d signal(s) of this run were never written", run.failed_signal_count)

    @override
    async def on_task_start(self, data: hooks.TaskStart) -> None:
        run = self._run_by_id[data.run_id]
        signals = InspectSignals(run.producer, log_images=data.spec.config.log_images is not False)
        run.signals[data.eval_id] = signals
        run.export([signals.task_start(data)])

    @override
    async def on_task_end(self, data: hooks.TaskEnd) -> None:
        run = self._run_by_id[data.run_id]
        # Read the header from the log file. After `eval()`, `data.log.reductions` is a lazy list,
        # and reading it loads every sample on this event loop without awaiting.
        header = await read_eval_log_async(data.log.location, header_only=True)
        run.export([run.signals[data.eval_id].task_end(dataclasses.replace(data, log=header))])

    @override
    async def on_sample_attempt_start(self, data: hooks.SampleAttemptStart) -> None:
        run = self._run_by_id[data.run_id]
        run.export([run.signals[data.eval_id].sample_attempt(data)])
        # By now Inspect has recorded the init span, `sample_init` and the sandbox setup.
        run.subscribe(data.eval_id, data.sample_id)

    @override
    async def on_sample_attempt_end(self, data: hooks.SampleAttemptEnd) -> None:
        run = self._run_by_id[data.run_id]
        run.sample_by_uuid[data.sample_id].unsubscribe()
        run.export([run.signals[data.eval_id].sample_attempt(data)])

    @override
    async def on_sample_end(self, data: hooks.SampleEnd) -> None:
        run = self._run_by_id[data.run_id]
        # Inspect calls no attempt hook for a sample whose sandbox setup fails. Export its transcript's events here.
        run.subscribe(data.eval_id, data.sample_id)
        run.sample_by_uuid.pop(data.sample_id).unsubscribe()
        if data.sample.timelines is None and transcript().timelines:
            # Under bounded transcripts Inspect hands hooks a long sample without its custom timelines.
            # The transcript still has them.
            sample = data.sample.model_copy(update={"timelines": list(transcript().timelines)})
            data = dataclasses.replace(data, sample=sample)
        run.export([run.signals[data.eval_id].sample_end(data)])
