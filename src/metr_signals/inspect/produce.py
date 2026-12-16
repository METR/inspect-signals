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
from inspect_ai.log import resolve_sample_attachments
from inspect_ai.model import ChatMessage
from pydantic import JsonValue
from pydantic_core import to_jsonable_python

from metr_signals.inspect._inspect_names import CallPoolIndex, MessagePoolIndex, condense_model_event_with_indices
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
    """Replace base64 data URIs with Inspect's marker, including plain text Inspect would retain."""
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


def log_producer(eval_id: str) -> Producer:
    """Return the producer for converting a finished log. Converting the log again gives the same sources and ids."""
    return Producer(f"/log/{eval_id}")


def sample_subject(sample_uuid: str) -> str:
    return f"sample/{sample_uuid}"


def task_subject(task_id: str) -> str:
    """Return a task's subject. Inspect's task id stays the same when `eval_set()` retries the task; the eval id changes."""
    return f"task/{task_id}"


@dataclasses.dataclass(frozen=True)
class InspectSignals:
    """Create signals for one eval, applying its image policy to every body."""

    producer: Producer
    log_images: bool = True

    def signal(
        self,
        name: str,
        subject: str,
        time: datetime.datetime | str,
        data: dict[str, JsonValue],
        originid: str | None = None,
    ) -> Signal:
        type = f"{TYPE_PREFIX}{name}{TYPE_VERSION}"
        if not self.log_images:
            data = {key: without_images(value) for key, value in data.items()}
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

    def sample_attempt(self, data: hooks.SampleAttemptStart | hooks.SampleAttemptEnd) -> Signal:
        name = "sample_attempt_start" if isinstance(data, hooks.SampleAttemptStart) else "sample_attempt_end"
        return self.signal(name, sample_subject(data.sample_id), datetime.datetime.now(datetime.UTC), data_values(data))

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
    for the first report, and for each report after the event completes.

    Each conversation message becomes one `message` signal. A later attempt writes its own messages,
    and the indexes run on across the sample's attempts.
    """

    def __init__(self, signals: InspectSignals, sample_uuid: str) -> None:
        self._signals: InspectSignals = signals
        self._subject: str = sample_subject(sample_uuid)
        self._messages: MessagePoolIndex = MessagePoolIndex()
        self._calls: CallPoolIndex = CallPoolIndex()
        self._event_uuids_with_a_signal: set[str] = set()

    def signals(self, event: Event) -> list[Signal]:
        """Return the signals for one report of an event: its new messages, then the event."""
        origin = event.uuid
        if origin is None:
            raise ValueError("an event has no uuid: the log was written before Inspect 0.3.113")
        out: list[Signal] = []
        if isinstance(event, ModelEvent):

            def add(name: str, data: Message | CallMessage) -> int:
                out.append(self._signals.signal(name, self._subject, event.timestamp, data_values(data)))
                return data.index

            event = condense_model_event_with_indices(
                event,
                messages=self._messages,
                calls=self._calls,
                walk_message=lambda message: message,
                walk_call_message=lambda message: message,
                add_message=lambda _hash, message: add("message", Message(self._messages.size, message)),
                add_call=lambda _hash, message: add("call_message", CallMessage(self._calls.size, message)),
            )
        if not event.pending or origin not in self._event_uuids_with_a_signal:
            out.append(self._signals.signal(event.event, self._subject, event.timestamp, jsonable(event), origin))
            self._event_uuids_with_a_signal.add(origin)
        return out
