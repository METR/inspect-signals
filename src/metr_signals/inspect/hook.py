"""The Inspect hook that writes signals during a run. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit

METR_SIGNALS_TO   the directory to write signals to. Setting it turns the hook on.
METR_SIGNALS_JOB  the Hawk job the run belongs to. Every `source` then starts `/runner/<job>/` and every signal has `job`.
"""

from __future__ import annotations

import datetime
import logging
import os
from collections.abc import Callable, Mapping, Sequence
from typing import override

from inspect_ai.event import Event, ModelEvent
from inspect_ai.hooks import Hooks, RunEnd, SampleAttemptEnd, SampleAttemptStart, SampleEnd, TaskEnd, TaskStart
from inspect_ai.log import Transcript, read_eval_log_async, transcript
from pydantic import JsonValue

from metr_signals.exporters import Exporter, open_exporter
from metr_signals.inspect.produce import InspectSignals, SampleEvents, local_producer, runner_producer
from metr_signals.signal import Signal

logger = logging.getLogger(__name__)

TO_ENV = "METR_SIGNALS_TO"
JOB_ENV = "METR_SIGNALS_JOB"
# Inspect's prefix for a reference to an attachment. Inspect's own constant and resolver are private.
ATTACHMENT = "attachment://"


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


def _resolve_attachments(value: JsonValue, attachments: Mapping[str, str]) -> JsonValue:
    """Return `value` with each `attachment://<key>` string replaced by the text Inspect stores under that key."""
    if isinstance(value, str) and value.startswith(ATTACHMENT):
        return attachments.get(value.removeprefix(ATTACHMENT), value)
    if isinstance(value, list):
        return [_resolve_attachments(item, attachments) for item in value]
    if isinstance(value, dict):
        return {key: _resolve_attachments(item, attachments) for key, item in value.items()}
    return value


def _with_resolved_call(event: Event, attachments: Mapping[str, str]) -> Event:
    """Return a model event with the attachment references in its provider call resolved.

    After the first report of a call, Inspect replaces the call's long strings with references to
    text it keeps on the transcript.
    """
    if not isinstance(event, ModelEvent) or event.call is None:
        return event
    request = _resolve_attachments(event.call.request, attachments)
    response = _resolve_attachments(event.call.response, attachments)
    return event.model_copy(update={"call": event.call.model_copy(update={"request": request, "response": response})})


class SignalHooks(Hooks):
    def __init__(self) -> None:
        self._exporter: Exporter | None = None
        self._tried_to_open_exporter = False
        self._unwritten_count = 0
        self._signals_by_run_id: dict[str, InspectSignals] = {}
        self._log_images_by_eval_id: dict[str, bool] = {}
        self._events_by_sample_uuid: dict[str, SampleEvents] = {}
        self._unsubscribe_by_sample_uuid: dict[str, Callable[[], None]] = {}
        self._followed_transcript_by_sample_uuid: dict[str, Transcript] = {}

    @override
    def enabled(self) -> bool:
        return TO_ENV in os.environ

    @override
    def needs_full_sample(self) -> bool:
        # The hook reads events from the transcript, so Inspect need not load a whole sample for `on_sample_end`.
        return False

    def _emit(self, signals: Sequence[Signal]) -> None:
        if not self._tried_to_open_exporter:
            self._tried_to_open_exporter = True
            try:
                self._exporter = open_exporter(os.environ[TO_ENV])
            except NotImplementedError as error:
                logger.error("signals are not being written: %s", error)
        if self._exporter is None:
            return
        failures = self._exporter.export(signals)
        if failures:
            # A failed write is logged and the run continues. Retrying and holding the run are
            # https://linear.app/metrevals/issue/PLT-1487.
            is_first_failure = self._unwritten_count == 0
            # Increment before logging: Inspect records the log line as an event, which re-enters this method.
            self._unwritten_count += len(failures)
            if is_first_failure:
                logger.error("signals are not being written, and the run goes on: %s", failures[0].reason)

    def _run(self, run_id: str, eval_set_id: str | None) -> InspectSignals:
        if run_id not in self._signals_by_run_id:
            job = os.environ.get(JOB_ENV)
            producer = runner_producer(job, run_id) if job else local_producer(run_id)
            self._signals_by_run_id[run_id] = InspectSignals(producer, run_id, eval_set_id)
        return self._signals_by_run_id[run_id]

    def _follow(self, run: InspectSignals, eval_id: str, sample_uuid: str) -> None:
        """Write the events the sample's transcript already has, then each event as Inspect records it."""
        current = transcript()  # each attempt at a sample has its own transcript
        already_followed = self._followed_transcript_by_sample_uuid.get(sample_uuid) is current
        if already_followed:
            return
        self._followed_transcript_by_sample_uuid[sample_uuid] = current
        # One `SampleEvents` per sample, because a message keeps its index across attempts.
        log_images = self._log_images_by_eval_id.get(eval_id, True)
        events = self._events_by_sample_uuid.setdefault(sample_uuid, SampleEvents(run, sample_uuid, log_images))
        events.new_attempt()

        def recorded(event: Event) -> None:
            self._emit(events.signals(_with_resolved_call(event, current.attachments)))

        for event in current.events:
            recorded(event)
        self._unsubscribe_by_sample_uuid[sample_uuid] = current.subscribe(recorded)

    def _stop_following(self, sample_uuid: str) -> None:
        unsubscribe = self._unsubscribe_by_sample_uuid.pop(sample_uuid, None)
        if unsubscribe is not None:
            unsubscribe()
            self._emit(self._events_by_sample_uuid[sample_uuid].unfinished())

    @override
    async def on_task_start(self, data: TaskStart) -> None:
        self._log_images_by_eval_id[data.spec.eval_id] = data.spec.config.log_images is not False
        self._emit([self._run(data.run_id, data.eval_set_id).task_start(data.spec, data.plan)])

    @override
    async def on_task_end(self, data: TaskEnd) -> None:
        self._log_images_by_eval_id.pop(data.eval_id, None)
        # Read the header from the log file. After `eval()`, `data.log.reductions` is a lazy list,
        # and reading it loads every sample on this event loop without awaiting.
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
        # By now Inspect has recorded the init span, `sample_init` and the sandbox setup.
        self._follow(run, data.eval_id, data.sample_id)

    @override
    async def on_sample_attempt_end(self, data: SampleAttemptEnd) -> None:
        self._stop_following(data.sample_id)
        run = self._run(data.run_id, data.eval_set_id)
        self._emit(
            [run.sample_attempt_end(data.eval_id, data.sample_id, data.attempt, data.will_retry, data.error, _now())]
        )

    @override
    async def on_sample_end(self, data: SampleEnd) -> None:
        # Inspect calls no attempt hook for a sample whose sandbox setup fails. Write the events of its transcript here.
        self._follow(self._run(data.run_id, data.eval_set_id), data.eval_id, data.sample_id)
        self._stop_following(data.sample_id)
        self._followed_transcript_by_sample_uuid.pop(data.sample_id, None)
        self._events_by_sample_uuid.pop(data.sample_id, None)
        sample = data.sample
        if sample.timelines is None and transcript().timelines:
            # Under bounded transcripts Inspect hands hooks a long sample without its custom timelines.
            # The transcript still has them.
            sample = sample.model_copy(update={"timelines": list(transcript().timelines)})
        self._emit([self._run(data.run_id, data.eval_set_id).sample_end(data.eval_id, sample)])

    @override
    async def on_run_end(self, data: RunEnd) -> None:
        # A sample that the end of the run cuts short never reaches `on_sample_attempt_end`.
        for sample_uuid in list(self._unsubscribe_by_sample_uuid):
            self._stop_following(sample_uuid)
        self._signals_by_run_id.pop(data.run_id, None)
        self._events_by_sample_uuid.clear()
        self._log_images_by_eval_id.clear()
        self._followed_transcript_by_sample_uuid.clear()
        if self._exporter is not None:
            self._exporter.shutdown()
        if self._unwritten_count:
            logger.error("%d signal(s) of this run were never written", self._unwritten_count)
        self._exporter, self._tried_to_open_exporter, self._unwritten_count = None, False, 0
