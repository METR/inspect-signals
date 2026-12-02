"""The live publisher: writes a signal when Inspect records an event and again when it completes.

METR_SIGNALS_TO   where signals go: a local directory. The hook is off without it.
METR_SIGNALS_JOB  the Hawk job this run belongs to. Hawk knows it and Inspect does not, so it
                  is a setting. With it, every `source` starts `/runner/<job>/`; without it,
                  `/inspect/` and the signals carry no job.

Events come from a subscription to each sample's transcript, which is how Inspect feeds its own
log: the subscriber is called when an event is recorded, in progress or not, and again when it
changes. It is an ordinary function that cannot await, so it hands each signal to a processor's
`emit`.

Where Inspect does await the hook, the hook waits until every signal emitted so far is written:
before every model call, and at the end of each sample, each task and the run. So while signals
cannot be written, a sample stops at its next model call, and nothing ends with a signal
unwritten. The wait has no timeout: the processor keeps exporting until the destination takes
the signals. The one exception is a run that is being stopped, whose ends wait a few seconds
and then let go, so that stopping it works.

What the wait does not cover: Inspect records a model call's own events after it has awaited the
hook, so those are written (or found unwritten) at the sample's next wait, not this one.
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
from inspect_ai.log import EvalError, Transcript, read_eval_log_async, transcript

from metr_signals.inspect.produce import InspectSignals, SampleEvents, local_publisher, runner_publisher
from metr_signals.processors import Processor, open_processor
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


def _cancelled(error: EvalError | None) -> bool:
    """Whether a sample ended because Inspect cancelled it (the run is being stopped).

    Inspect records the cancellation as the sample's error, and its message starts with the
    exception's name: asyncio's `CancelledError` or trio's `Cancelled`.
    """
    return error is not None and error.message.startswith("Cancelled")


class SignalHooks(Hooks):
    # How long a sample, a task or a run that is being stopped waits for its unwritten signals.
    # One that is not being stopped waits for as long as it takes.
    stopping_seconds = 5.0

    def __init__(self) -> None:
        self._processor: Processor | None = None
        self._no_exporter: str | None = None  # why there is no processor for METR_SIGNALS_TO
        self._stopping: set[str] = set()  # run ids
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
                self._no_exporter = str(error)
        if self._processor is not None:
            for signal in signals:
                self._processor.emit(signal)

    async def _written(self, stopping: bool = False) -> None:
        """Wait until every signal emitted so far is written: for as long as it takes, or for
        `stopping_seconds` when what is ending was stopped."""
        timeout = self.stopping_seconds if stopping else None
        if self._processor is not None:
            await self._processor.force_flush(timeout)
        while self._no_exporter is not None and not stopping:
            # Nothing can be published, so nothing may go on: the same hold as a destination
            # that is down, which only a person can end.
            logger.error("the run is held, no signal can be written: %s", self._no_exporter)
            await anyio.sleep(60)

    def _run(self, run_id: str, eval_set_id: str | None) -> InspectSignals:
        if run_id not in self._runs:
            job = os.environ.get(JOB_ENV)
            publisher = runner_publisher(job, run_id) if job else local_publisher(run_id)
            self._runs[run_id] = InspectSignals(publisher, run_id, eval_set_id)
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
        # Inspect awaits this before every model call, so here a sample stops while signals
        # cannot be written.
        await self._written()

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
        if log.status == "cancelled":
            self._stopping.add(data.run_id)
        try:
            run = self._run(data.run_id, data.eval_set_id)
            self._emit([run.task_end(log.model_copy(update={"reductions": reductions}))])
        finally:
            await self._written(stopping=data.run_id in self._stopping)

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
        # Inspect ends a cancelled sample where cancellation cannot reach, so an endless wait
        # here could only be ended by killing the process.
        await self._written(stopping=_cancelled(sample.error))

    @override
    async def on_run_end(self, data: RunEnd) -> None:
        stopping = data.exception is not None or data.run_id in self._stopping
        self._stopping.discard(data.run_id)
        self._runs.pop(data.run_id, None)
        # A sample cut short with the run never reaches on_sample_end.
        for sample_id in list(self._unsubscribe):
            self._stop_following(sample_id)
        for kept in (self._samples, self._following, self._retried_text, self._log_images):
            kept.clear()
        try:
            await self._written(stopping)
        finally:
            self._no_exporter = None
            if self._processor is not None:
                processor, self._processor = self._processor, None
                await processor.shutdown(self.stopping_seconds if stopping else None)
