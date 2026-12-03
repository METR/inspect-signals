"""The live producer: writes a signal when Inspect records an event and again when it completes.

METR_SIGNALS_TO   where signals go: a local directory. The hook is off without it.
METR_SIGNALS_JOB  the Hawk job the run belongs to. Hawk knows it and Inspect does not, so it is a
                  setting. With it every `source` starts `/runner/<job>/` and every signal carries
                  the job; without it sources start `/inspect/`.

Events come from a subscription to each sample's transcript, which is how Inspect feeds its own
log: the subscriber is called when an event is recorded, in progress or not, and again when it
changes. It cannot await, so it writes the event's signals there and then.

A write that fails does not change the run. The first failure is logged, and the number of
signals lost when the run ends; their streams then have holes, which `log_from_signals` refuses.
"""

from __future__ import annotations

import datetime
import logging
import os
from collections.abc import Callable, Mapping, Sequence
from typing import Any, override

from inspect_ai.event import Event, ModelEvent
from inspect_ai.hooks import Hooks, RunEnd, SampleAttemptEnd, SampleAttemptStart, SampleEnd, TaskEnd, TaskStart
from inspect_ai.log import Transcript, read_eval_log_async, transcript

from metr_signals.exporters import Exporter, open_exporter
from metr_signals.inspect.produce import InspectSignals, SampleEvents, local_producer, runner_producer
from metr_signals.signal import Signal

logger = logging.getLogger(__name__)

TO_ENV = "METR_SIGNALS_TO"
JOB_ENV = "METR_SIGNALS_JOB"
ATTACHMENT = "attachment://"


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


def _text_back(value: Any, attachments: Mapping[str, str]) -> Any:
    """`value` with each `attachment://<key>` string swapped for the text Inspect keeps under that key."""
    if isinstance(value, str) and value.startswith(ATTACHMENT):
        return attachments.get(value.removeprefix(ATTACHMENT), value)
    if isinstance(value, list):
        return [_text_back(item, attachments) for item in value]
    if isinstance(value, dict):
        return {key: _text_back(item, attachments) for key, item in value.items()}
    return value


def _with_call_text(event: Event, attachments: Mapping[str, str]) -> Event:
    """A model event with its provider call whole: Inspect swaps a call's long strings for references to
    text it keeps on the transcript, and a subscriber sees the call whole only in the first report of it."""
    if not isinstance(event, ModelEvent) or event.call is None:
        return event
    request = _text_back(event.call.request, attachments)
    response = _text_back(event.call.response, attachments)
    return event.model_copy(update={"call": event.call.model_copy(update={"request": request, "response": response})})


class SignalHooks(Hooks):
    def __init__(self) -> None:
        self._exporter: Exporter | None = None
        self._opened = False  # METR_SIGNALS_TO has been tried, whether or not there is an exporter for it
        self._unwritten = 0  # signals of this run whose export failed
        self._runs: dict[str, InspectSignals] = {}
        self._log_images: dict[str, bool] = {}  # eval id -> the task's `log_images`
        self._samples: dict[str, SampleEvents] = {}  # by sample uuid, until the sample ends
        self._unsubscribe: dict[str, Callable[[], None]] = {}  # by sample uuid, while an attempt is followed
        self._followed: dict[str, Transcript] = {}  # by sample uuid: the transcript last followed
        self._retried_text: dict[str, dict[str, str]] = {}  # by sample uuid: attachments of its retried attempts

    @override
    def enabled(self) -> bool:
        return TO_ENV in os.environ

    @override
    def needs_full_sample(self) -> bool:
        return False

    def _emit(self, signals: Sequence[Signal]) -> None:
        if not self._opened:
            self._opened = True
            try:
                self._exporter = open_exporter(os.environ[TO_ENV])
            except NotImplementedError as error:
                logger.error("signals are not being written: %s", error)
        if self._exporter is None:
            return
        failures = self._exporter.export(signals)
        if failures:
            first = self._unwritten == 0
            # Counted before it is logged: a record logged during a sample becomes an Inspect
            # event, which comes back here as more signals to write.
            self._unwritten += len(failures)
            if first:
                logger.error("signals are not being written, and the run goes on: %s", failures[0].reason)

    def _run(self, run_id: str, eval_set_id: str | None) -> InspectSignals:
        if run_id not in self._runs:
            job = os.environ.get(JOB_ENV)
            producer = runner_producer(job, run_id) if job else local_producer(run_id)
            self._runs[run_id] = InspectSignals(producer, run_id, eval_set_id)
        return self._runs[run_id]

    def _follow(self, run: InspectSignals, eval_id: str, sample_id: str) -> None:
        """Write what the sample's current transcript holds, and each event it records from here on.

        Does nothing for a transcript that has been followed already.
        """
        current = transcript()  # each attempt at a sample has its own, and is written whole
        if self._followed.get(sample_id) is current:
            return
        self._followed[sample_id] = current
        # One per sample, not per attempt: a message keeps its index across attempts.
        events = self._samples.setdefault(sample_id, SampleEvents(run, sample_id, self._log_images.get(eval_id, True)))
        events.new_attempt()

        def recorded(event: Event) -> None:
            self._emit(events.signals(_with_call_text(event, current.attachments)))

        for event in current.events:
            recorded(event)
        self._unsubscribe[sample_id] = current.subscribe(recorded)

    def _stop_following(self, sample_id: str) -> None:
        unsubscribe = self._unsubscribe.pop(sample_id, None)
        if unsubscribe is not None:
            unsubscribe()
            # An event that never completed: the last report held for it.
            self._emit(self._samples[sample_id].unfinished())

    @override
    async def on_task_start(self, data: TaskStart) -> None:
        self._log_images[data.spec.eval_id] = data.spec.config.log_images is not False
        self._emit([self._run(data.run_id, data.eval_set_id).task_start(data.spec, data.plan)])

    @override
    async def on_task_end(self, data: TaskEnd) -> None:
        self._log_images.pop(data.eval_id, None)
        # The header comes from the log's file, not from `data.log`. After `eval()` that log's
        # reductions are a list Inspect has not loaded, and looking inside it reads the whole
        # file, every sample, on this event loop without awaiting.
        try:
            header = await read_eval_log_async(data.log.location, header_only=True)
        except OSError as error:
            logger.warning("task_end is written without the log's reductions: %s", error)
            header = data.log.model_copy(update={"reductions": None})
        self._emit([self._run(data.run_id, data.eval_set_id).task_end(header)])

    @override
    async def on_sample_attempt_start(self, data: SampleAttemptStart) -> None:
        run = self._run(data.run_id, data.eval_set_id)
        self._emit([run.sample_attempt_start(data.eval_id, data.sample_id, data.attempt, _now())])
        # Inspect has already recorded the init span, sample_init and the sandbox's setup.
        self._follow(run, data.eval_id, data.sample_id)

    @override
    async def on_sample_attempt_end(self, data: SampleAttemptEnd) -> None:
        self._stop_following(data.sample_id)
        if data.will_retry:
            # Inspect keeps this attempt's last events on the finished sample (error_retries), their
            # long strings as references to text on this attempt's transcript. Keep the text:
            # a long sample is handed to on_sample_end without it.
            self._retried_text.setdefault(data.sample_id, {}).update(transcript().attachments)
        run = self._run(data.run_id, data.eval_set_id)
        self._emit(
            [run.sample_attempt_end(data.eval_id, data.sample_id, data.attempt, data.will_retry, data.error, _now())]
        )

    @override
    async def on_sample_end(self, data: SampleEnd) -> None:
        run = self._run(data.run_id, data.eval_set_id)
        # A sample whose sandbox setup fails has no attempt start or end, and its transcript is
        # its last. Write what it holds.
        self._follow(run, data.eval_id, data.sample_id)
        self._stop_following(data.sample_id)
        self._followed.pop(data.sample_id, None)
        self._samples.pop(data.sample_id, None)
        sample = data.sample
        retried_text = self._retried_text.pop(data.sample_id, None)
        if retried_text:
            sample = sample.model_copy(update={"attachments": {**retried_text, **sample.attachments}})
        if sample.timelines is None and transcript().timelines:
            # When Inspect has moved a long sample's events out of memory it hands hooks the
            # sample without its custom timelines. They are still on the transcript, and a
            # timeline names its events by uuid, so it is small.
            sample = sample.model_copy(update={"timelines": list(transcript().timelines)})
        self._emit([run.sample_end(data.eval_id, sample)])

    @override
    async def on_run_end(self, data: RunEnd) -> None:
        # A sample cut short with the run never reaches on_sample_attempt_end.
        for sample_id in list(self._unsubscribe):
            self._stop_following(sample_id)
        self._runs.pop(data.run_id, None)
        for kept in (self._samples, self._log_images, self._followed, self._retried_text):
            kept.clear()
        if self._exporter is not None:
            self._exporter.shutdown()
        if self._unwritten:
            logger.error("%d signal(s) of this run were never written", self._unwritten)
        self._exporter, self._opened, self._unwritten = None, False, 0
