"""Inspect's signal types, as the event spec defines them: https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit"""

from __future__ import annotations

import dataclasses
import datetime
import re
from typing import overload

import inspect_ai
import pydantic
from inspect_ai import hooks
from inspect_ai.event import Event, ModelEvent
from inspect_ai.log import (
    CallPoolIndex,
    MessagePoolIndex,
    condense_model_event_with_indices,
    resolve_sample_attachments,
)
from inspect_ai.model import ChatMessage
from pydantic import JsonValue
from pydantic_core import to_jsonable_python

from metr_signals.signal import Producer, Signal

TYPE_PREFIX = "org.metr.inspect."
TYPE_VERSION = ".v1"
DATASCHEMA = f"urn:metr:inspect:{inspect_ai.__version__}"

# Inspect's placeholder for an image when `log_images` is off. Inspect's own constant and walker are private.
IMAGE_REMOVED = "<base64-data-removed>"
_DATA_URI = re.compile(r"^data:[^,]*;base64,")


@dataclasses.dataclass(frozen=True)
class Message:
    """The `data` of a `message` signal: one message of a sample's conversation."""

    index: int
    message: ChatMessage


@dataclasses.dataclass(frozen=True)
class CallMessage:
    """The `data` of a `call_message` signal: one message of a raw provider request."""

    index: int
    message: JsonValue


# The `data` of a signal that is not an Inspect event. For the first five it is what Inspect passes the hook of that name.
type SignalData = (
    hooks.TaskStart
    | hooks.TaskEnd
    | hooks.SampleAttemptStart
    | hooks.SampleAttemptEnd
    | hooks.SampleEnd
    | Message
    | CallMessage
)


@overload
def jsonable(value: pydantic.BaseModel) -> dict[str, JsonValue]: ...
@overload
def jsonable(value: object) -> JsonValue: ...
def jsonable(value: object) -> JsonValue:
    """Return an Inspect object as JSON values, leaving out fields that are None, as Inspect does in a log."""
    return to_jsonable_python(value, exclude_none=True, fallback=lambda _: None)


def data_values(data: SignalData) -> dict[str, JsonValue]:
    """Return every field of a signal's data as JSON values."""
    # Convert each field by itself: as one value, pydantic writes an infinity in Inspect's metadata as null.
    return {field.name: jsonable(getattr(data, field.name)) for field in dataclasses.fields(data)}


def without_images(value: JsonValue) -> JsonValue:
    """Return `value` with every base64 data URI replaced by Inspect's placeholder.

    This also replaces a data URI that is plain text, which Inspect keeps.
    """
    if isinstance(value, str):
        return IMAGE_REMOVED if _DATA_URI.match(value) else value
    if isinstance(value, list):
        return [without_images(item) for item in value]
    if isinstance(value, dict):
        return {key: without_images(item) for key, item in value.items()}
    return value


def name_of(signal: Signal) -> str:
    """Return the `<name>` in a signal's `type`."""
    return signal.type.removeprefix(TYPE_PREFIX).removesuffix(TYPE_VERSION)


def runner_producer(job: str, run_id: str) -> Producer:
    """Return the producer for a run under a Hawk job. The Signal Stream checks that its sources start with the job."""
    return Producer(f"/runner/{job}/{run_id}", job)


def local_producer(run_id: str) -> Producer:
    """Return the producer for a run with no Hawk job. Inspect generates the run id, so a restarted run has new sources."""
    return Producer(f"/inspect/{run_id}")


def log_producer(eval_id: str, job: str | None = None) -> Producer:
    """Return the producer for converting a finished log. Converting the log again gives the same sources and ids."""
    return Producer(f"/log/{eval_id}", job)


def sample_subject(sample_uuid: str) -> str:
    return f"sample/{sample_uuid}"


def task_subject(task_id: str) -> str:
    """Return a task's subject. Inspect's task id stays the same when `eval_set()` retries the task; the eval id changes."""
    return f"task/{task_id}"


@dataclasses.dataclass(frozen=True)
class InspectSignals:
    """Create Inspect's signals for one producer, with one stream for each task and each sample."""

    producer: Producer

    def signal(
        self,
        name: str,
        subject: str,
        time: datetime.datetime | str,
        data: dict[str, JsonValue],
        originid: str | None = None,
    ) -> Signal:
        type = f"{TYPE_PREFIX}{name}{TYPE_VERSION}"
        if isinstance(time, str):  # a log holds its own times as text
            time = datetime.datetime.fromisoformat(time)
        return self.producer.signal(
            type, subject, time, data, subject=subject, dataschema=DATASCHEMA, originid=originid
        )

    def task_start(self, data: hooks.TaskStart) -> Signal:
        return self.signal("task_start", task_subject(data.spec.task_id), data.spec.created, data_values(data))

    def task_end(self, data: hooks.TaskEnd) -> Signal:
        # The log of a killed run has no completion time.
        time = data.log.stats.completed_at or data.log.stats.started_at or data.log.eval.created
        return self.signal("task_end", task_subject(data.log.eval.task_id), time, data_values(data))

    def sample_attempt_start(self, data: hooks.SampleAttemptStart, time: datetime.datetime) -> Signal:
        return self.signal("sample_attempt_start", sample_subject(data.sample_id), time, data_values(data))

    def sample_attempt_end(self, data: hooks.SampleAttemptEnd, time: datetime.datetime) -> Signal:
        return self.signal("sample_attempt_end", sample_subject(data.sample_id), time, data_values(data))

    def sample_end(self, data: hooks.SampleEnd) -> Signal:
        sample = data.sample
        # A retried sample keeps events of its failed attempts in `error_retries`. Their provider calls
        # refer to text in the sample's attachments, so resolve the attachments. The events have their own signals.
        resolved = resolve_sample_attachments(sample.model_copy(update={"events": []}), "full")
        # A sample logged before Inspect 0.3.154 has no `completed_at`.
        time = sample.completed_at or (sample.events[-1].timestamp if sample.events else sample.started_at)
        if time is None:
            raise ValueError(f"sample {data.sample_id} has no completion time, start time or events")
        values = data_values(dataclasses.replace(data, sample=resolved))
        return self.signal("sample_end", sample_subject(data.sample_id), time, values)


class SampleEvents:
    """Convert one sample's events to signals.

    Inspect reports an event when it is recorded and each time it changes. `signals` returns a signal
    for the first report and for the completion, and none for the reports in between.

    Each conversation message becomes one `message` signal. A message keeps its index across the
    sample's attempts.
    """

    def __init__(self, signals: InspectSignals, sample_uuid: str, log_images: bool = True) -> None:
        self._signals: InspectSignals = signals
        self._subject: str = sample_subject(sample_uuid)
        self._log_images: bool = log_images
        self._messages: MessagePoolIndex = MessagePoolIndex()
        self._calls: CallPoolIndex = CallPoolIndex()
        self._event_uuids_with_a_signal: set[str] = set()

    def _json(self, data: dict[str, JsonValue]) -> dict[str, JsonValue]:
        return data if self._log_images else {key: without_images(value) for key, value in data.items()}

    def _condensed(self, event: ModelEvent, out: list[Signal]) -> ModelEvent:
        """Return the model event with its messages replaced by indexes. Append a signal to `out` for each new message."""

        def add(name: str, data: Message | CallMessage) -> int:
            values = self._json(data_values(data))
            out.append(self._signals.signal(name, self._subject, event.timestamp, values))
            return data.index

        return condense_model_event_with_indices(
            event,
            messages=self._messages,
            calls=self._calls,
            walk_message=lambda message: message,
            walk_call_message=lambda message: message,
            add_message=lambda _hash, message: add("message", Message(self._messages.size, message)),
            add_call=lambda _hash, message: add("call_message", CallMessage(self._calls.size, message)),
        )

    def signals(self, event: Event) -> list[Signal]:
        """Return the signals for one report of an event: its new messages, then the event."""
        out: list[Signal] = []
        if isinstance(event, ModelEvent):
            event = self._condensed(event, out)
        if event.uuid is None:
            raise ValueError("an event has no uuid: the log was written before Inspect 0.3.113")
        report_in_between = bool(event.pending) and event.uuid in self._event_uuids_with_a_signal
        if not report_in_between:
            self._event_uuids_with_a_signal.add(event.uuid)
            data = self._json(jsonable(event))
            # `originid` is Inspect's id for the event. Two reports of one event share it, and a consumer keeps the later.
            out.append(self._signals.signal(event.event, self._subject, event.timestamp, data, originid=event.uuid))
        return out
