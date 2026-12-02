"""The live producer: an Inspect hook that writes a signal for what Inspect tells hooks.

METR_SIGNALS_FILE    where the JSONL goes; the hook is off without it
METR_SIGNALS_WRITER  the start of every `source`, the part a credential can vouch for; "/inspect"
                     by default, and Hawk would set "/runner/<job id>"
"""

from __future__ import annotations

import datetime
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any, override

from inspect_ai.event import Event, ModelEvent
from inspect_ai.hooks import (
    Hooks,
    RunEnd,
    SampleAttemptEnd,
    SampleAttemptStart,
    SampleEnd,
    SampleEvent,
    TaskEnd,
    TaskStart,
)
from inspect_ai.log import transcript

from metr_signals.fmt import Producer, SampleEvents, Signal, run_writer
from metr_signals.sink import JsonlSink, Sink

FILE_ENV = "METR_SIGNALS_FILE"
WRITER_ENV = "METR_SIGNALS_WRITER"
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


class SignalHooks(Hooks):
    def __init__(self) -> None:
        self._sink: Sink | None = None
        self._producers: dict[str, Producer] = {}
        self._samples: dict[str, SampleEvents] = {}
        self._retried_text: dict[str, dict[str, str]] = {}

    @override
    def enabled(self) -> bool:
        return FILE_ENV in os.environ

    @override
    def needs_full_sample(self) -> bool:
        return False

    def _write(self, signal: Signal) -> None:
        if self._sink is None:
            self._sink = JsonlSink(Path(os.environ[FILE_ENV]))
        self._sink.write(signal)

    def _producer(self, run_id: str, eval_set_id: str | None) -> Producer:
        if run_id not in self._producers:
            writer = run_writer(run_id, os.environ.get(WRITER_ENV, "/inspect"))
            self._producers[run_id] = Producer(writer, run_id, eval_set_id, lane="live")
        return self._producers[run_id]

    def _publish_event(self, producer: Producer, sample_uuid: str, event: Event) -> None:
        if isinstance(event, ModelEvent) and event.call is not None:
            # While a sample runs, Inspect swaps long strings in the provider call for references
            # to text it keeps on the sample's transcript. Put the text back so the signal is whole.
            attachments = transcript().attachments
            call = event.call.model_copy(
                update={
                    "request": _text_back(event.call.request, attachments),
                    "response": _text_back(event.call.response, attachments),
                }
            )
            event = event.model_copy(update={"call": call})
        if sample_uuid not in self._samples:
            self._samples[sample_uuid] = SampleEvents(producer, sample_uuid)
        for signal in self._samples[sample_uuid].signals(event):
            self._write(signal)

    @override
    async def on_task_start(self, data: TaskStart) -> None:
        self._write(self._producer(data.run_id, data.eval_set_id).task_start(data.spec, data.plan))

    @override
    async def on_task_end(self, data: TaskEnd) -> None:
        self._write(self._producer(data.run_id, data.eval_set_id).task_end(data.log))

    @override
    async def on_sample_attempt_start(self, data: SampleAttemptStart) -> None:
        producer = self._producer(data.run_id, data.eval_set_id)
        self._write(producer.sample_attempt_start(data.eval_id, data.sample_id, data.attempt, _now()))
        # Inspect starts handing events to hooks only after the sample's setup, so the first few
        # (the init span, sample_init, sandbox setup) are read from the transcript here.
        # In-progress ones are left for their completion.
        for event in transcript().events:
            if not event.pending:
                self._publish_event(producer, data.sample_id, event)

    @override
    async def on_sample_event(self, data: SampleEvent) -> None:
        self._publish_event(self._producer(data.run_id, data.eval_set_id), data.sample_id, data.event)

    @override
    async def on_sample_attempt_end(self, data: SampleAttemptEnd) -> None:
        if data.will_retry:
            # Inspect keeps a few of this attempt's events on the finished sample (error_retries),
            # with long strings of their provider calls still swapped for references to text on
            # this attempt's transcript. Keep that text so on_sample_end can put it back.
            self._retried_text.setdefault(data.sample_id, {}).update(transcript().attachments)
        producer = self._producer(data.run_id, data.eval_set_id)
        self._write(
            producer.sample_attempt_end(data.eval_id, data.sample_id, data.attempt, data.will_retry, data.error, _now())
        )

    @override
    async def on_sample_end(self, data: SampleEnd) -> None:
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
        self._write(self._producer(data.run_id, data.eval_set_id).sample_end(data.eval_id, sample))

    @override
    async def on_run_end(self, data: RunEnd) -> None:
        if self._sink is not None:
            self._sink.close()
            self._sink = None
