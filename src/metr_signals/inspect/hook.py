"""The live producer: writes a signal when Inspect records an event and again when it completes.

METR_SIGNALS_TO   where signals go: a local directory. The hook is off without it.
METR_SIGNALS_JOB  the Hawk job this run belongs to. Hawk knows it and Inspect does not, so it
                  is a setting. With it, every `source` starts `/runner/<job>/`; without it,
                  `/inspect/` and the signals carry no job.

Events come from a subscription to each sample's transcript, which is how Inspect feeds its own
log: the subscriber is called when an event is recorded, in progress or not, and again when it
changes. It is an ordinary function that cannot await, so it hands each signal to a processor's
`emit`.

Inspect awaits the hook before every model call, and there the hook asks the processor whether
it is behind: whether a signal has gone unwritten for longer than it tolerates (five seconds).
If not, the hook returns at once. If so, the sample waits there until every signal emitted so
far is written, however long that takes. The time spent waiting is not working time, so it is
not charged to the sample's working limit; it is clock time, so the sample's time limit still
runs, and a sample whose time limit passes while it waits ends there.

At the end of a run the hook shuts the processor down: it gets `shutdown_seconds` to write what
is left, and then the run ends whatever happened.
"""

from __future__ import annotations

import datetime
import logging
import os
from collections.abc import Callable, Mapping
from typing import Any, override

import anyio
from inspect_ai.event import Event, ModelEvent
from inspect_ai.hooks import (
    BeforeModelGenerate,
    Hooks,
    RunEnd,
    SampleAttemptEnd,
    SampleAttemptStart,
    SampleEnd,
    TaskEnd,
    TaskStart,
)
from inspect_ai.log import Transcript, read_eval_log_async, transcript
from inspect_ai.util import suspend_working_limit

from metr_signals import processors
from metr_signals.inspect.produce import (
    InspectSignals,
    SampleEvents,
    local_producer,
    required_fields,
    runner_producer,
)
from metr_signals.processors import Processor
from metr_signals.signal import Signal

logger = logging.getLogger(__name__)

TO_ENV = "METR_SIGNALS_TO"
JOB_ENV = "METR_SIGNALS_JOB"
ATTACHMENT = "attachment://"


def open_processor(address: str) -> Processor:
    """The processor for an address, whose exporter keeps each Inspect type's required fields in `data`."""
    return processors.open_processor(address, required_fields)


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


class SignalHooks(Hooks):
    # How long the end of a run gives the signals still unwritten. After that they are lost, and
    # the run ends: Kubernetes gives a pod 30 seconds by default, and so does OpenTelemetry an export.
    shutdown_seconds = 30.0
    # How often a sample that is being held says so.
    hold_log_seconds = 60.0

    def __init__(self) -> None:
        self._processor: Processor | None = None
        self._no_exporter: str | None = None  # why there is no processor for METR_SIGNALS_TO
        self._runs: dict[str, InspectSignals] = {}
        self._log_images: dict[str, bool] = {}  # eval id -> the task's `log_images`
        # By sample uuid, from a sample's first hook call to its `on_sample_end`.
        self._samples: dict[str, SampleEvents] = {}
        self._following: dict[str, Transcript] = {}
        self._unsubscribe: dict[str, Callable[[], None]] = {}
        self._retried_text: dict[str, dict[str, str]] = {}

    @override
    def enabled(self) -> bool:
        return TO_ENV in os.environ

    @override
    def needs_full_sample(self) -> bool:
        return False

    def _emit(self, signals: list[Signal]) -> None:
        if self._processor is None and self._no_exporter is None:
            try:
                self._processor = open_processor(os.environ[TO_ENV])
            except NotImplementedError as error:
                # Set before it is logged: a record logged during a sample becomes an Inspect
                # event, which comes back here and has to find nothing left to do.
                self._no_exporter = str(error)
                logger.error(
                    "signals are not being written, and the run will be held at its first model call: %s", error
                )
        if self._processor is not None:
            for signal in signals:
                self._processor.emit(signal)

    async def _hold_until_written(self) -> None:
        """Wait, for as long as it takes, until every signal emitted so far is written.

        The time spent here is waiting, not working, as Inspect counts the time a sample waits
        on a person or an approver. The sample's time limit is clock time and is left to run.
        """
        with suspend_working_limit():
            why = self._no_exporter or "signals have gone unwritten for too long"
            # Logged from the sample, so the sample's own record shows that it was held.
            logger.warning("held before a model call: %s", why)
            started = anyio.current_time()
            say_at = started + self.hold_log_seconds
            while not await self._all_written(say_at - anyio.current_time()):
                # The answer can be an immediate no: there is no exporter for the address, or the
                # processor has closed with signals lost. It is the same hold as for a destination
                # that is down, until a person stops the run.
                await anyio.sleep_until(say_at)
                logger.warning("still held before a model call after %.0f seconds: %s", say_at - started, why)
                say_at += self.hold_log_seconds

    def _behind(self) -> bool:
        """Whether a sample should stop before its next model call: nothing is awaited to find out."""
        if self._no_exporter is not None:
            return True
        return self._processor is not None and self._processor.behind

    async def _all_written(self, timeout: float) -> bool:
        if self._no_exporter is not None:
            return False
        return self._processor is None or await self._processor.force_flush(max(0.0, timeout))

    def _run(self, run_id: str, eval_set_id: str | None) -> InspectSignals:
        if run_id not in self._runs:
            job = os.environ.get(JOB_ENV)
            producer = runner_producer(job, run_id) if job else local_producer(run_id)
            self._runs[run_id] = InspectSignals(producer, run_id, eval_set_id)
        return self._runs[run_id]

    def _follow(self, run: InspectSignals, eval_id: str, sample_id: str) -> None:
        """Publish what the sample's current transcript holds, and each event it records from here on.

        Each attempt at a sample has a transcript of its own. Does nothing for one already followed.
        """
        current = transcript()
        if self._following.get(sample_id) is current:
            return
        self._stop_following(sample_id)
        self._following[sample_id] = current
        # One per sample, not per attempt: a message keeps its index across attempts.
        events = self._samples.setdefault(sample_id, SampleEvents(run, sample_id, self._log_images.get(eval_id, True)))
        events.new_attempt()

        def recorded(event: Event) -> None:
            if isinstance(event, ModelEvent) and event.call is not None:
                # Inspect swaps long strings in a provider call for references to text it keeps
                # on the transcript. A subscriber sees the call whole only in the report that
                # first carries it, so put the text back in every report.
                call = event.call.model_copy(
                    update={
                        "request": _text_back(event.call.request, current.attachments),
                        "response": _text_back(event.call.response, current.attachments),
                    }
                )
                event = event.model_copy(update={"call": call})
            self._emit(events.signals(event))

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
    async def on_before_model_generate(self, data: BeforeModelGenerate) -> None:
        # Inspect awaits this before every attempt at a generation, so here a sample stops once
        # signals have gone unwritten for too long. It does not await it for a provider-native
        # compaction request (`Model.compact`), which is therefore not held.
        if self._behind():
            await self._hold_until_written()

    @override
    async def on_task_start(self, data: TaskStart) -> None:
        self._log_images[data.spec.eval_id] = data.spec.config.log_images is not False
        self._emit([self._run(data.run_id, data.eval_set_id).task_start(data.spec, data.plan)])

    @override
    async def on_task_end(self, data: TaskEnd) -> None:
        self._log_images.pop(data.eval_id, None)
        log = data.log
        reductions = log.reductions
        if getattr(reductions, "_lazy_data", None) is not None:
            # After `eval()` this list is one Inspect has not loaded (its LazyList, which keeps
            # `_lazy_data` until it has). Looking inside it reads the whole log file, every
            # sample, on this event loop without awaiting. The file's header holds the same list
            # and is a small read.
            try:
                reductions = (await read_eval_log_async(log.location, header_only=True)).reductions
            except OSError as error:
                logger.warning("task_end is published without the log's reductions: %s", error)
                reductions = None
        run = self._run(data.run_id, data.eval_set_id)
        self._emit([run.task_end(log.model_copy(update={"reductions": reductions}))])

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
            # Inspect keeps a few of this attempt's events on the finished sample (error_retries),
            # with long strings of their provider calls still swapped for references to text on
            # this attempt's transcript. Keep that text so on_sample_end can put it back.
            self._retried_text.setdefault(data.sample_id, {}).update(transcript().attachments)
        run = self._run(data.run_id, data.eval_set_id)
        self._emit(
            [run.sample_attempt_end(data.eval_id, data.sample_id, data.attempt, data.will_retry, data.error, _now())]
        )

    @override
    async def on_sample_end(self, data: SampleEnd) -> None:
        run = self._run(data.run_id, data.eval_set_id)
        # An attempt that fails while its sandbox is being set up has no attempt start or end,
        # and its transcript is the sample's last. Publish what it holds.
        self._follow(run, data.eval_id, data.sample_id)
        self._stop_following(data.sample_id)
        self._following.pop(data.sample_id, None)
        self._samples.pop(data.sample_id, None)

        sample = data.sample
        retried_text = self._retried_text.pop(data.sample_id, None)
        if retried_text:
            sample = sample.model_copy(update={"attachments": {**retried_text, **sample.attachments}})
        if sample.timelines is None and transcript().timelines:
            # When Inspect has moved a long sample's events out of memory it hands hooks the
            # sample without its custom timelines. They are still on the transcript, and a
            # timeline is written as a list of event uuids, so it is small.
            sample = sample.model_copy(update={"timelines": list(transcript().timelines)})
        self._emit([run.sample_end(data.eval_id, sample)])

    @override
    async def on_run_end(self, data: RunEnd) -> None:
        self._runs.pop(data.run_id, None)
        # A sample cut short with the run never reaches on_sample_end.
        for sample_id in list(self._unsubscribe):
            self._stop_following(sample_id)
        for kept in (self._samples, self._following, self._retried_text, self._log_images):
            kept.clear()
        self._no_exporter = None
        if self._processor is not None:
            # Kept until it has shut down. When a run is stopped, Inspect cancels this call and
            # makes it again where it cannot be cancelled, and that second call does the waiting.
            await self._processor.shutdown(self.shutdown_seconds)
            self._processor = None
