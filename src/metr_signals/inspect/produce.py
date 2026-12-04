"""Inspect's signal types, as the event spec defines them: https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit"""

from __future__ import annotations

import dataclasses
import datetime
import hashlib
import json
import re
from typing import ClassVar, NamedTuple, overload

import inspect_ai
import pydantic
from inspect_ai.event import Event, ModelEvent
from inspect_ai.log import (
    CallPoolIndex,
    EvalError,
    EvalLog,
    EvalPlan,
    EvalSample,
    EvalSpec,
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


@overload
def jsonable(value: pydantic.BaseModel) -> dict[str, JsonValue]: ...
@overload
def jsonable(value: object) -> JsonValue: ...
def jsonable(value: object) -> JsonValue:
    """Return an Inspect object as JSON values, leaving out fields that are None, as Inspect does in a log."""
    return to_jsonable_python(value, exclude_none=True, fallback=lambda _: None)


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


class SignalData(pydantic.BaseModel, frozen=True):
    """The `data` of a signal type that is not an Inspect event. `name` is the `<name>` in the signal's `type`."""

    name: ClassVar[str]

    def to_json_values(self) -> dict[str, JsonValue]:
        """Return every field as JSON values. Inside a field, None is left out, as Inspect does in a log."""
        # Convert each field by itself: as part of this model, pydantic writes an infinity in Inspect's metadata as null.
        return {field: jsonable(getattr(self, field)) for field in type(self).model_fields}


class _RunData(SignalData, frozen=True):
    eval_set_id: str | None = None
    run_id: str
    eval_id: str


class TaskStart(_RunData, frozen=True):
    name: ClassVar[str] = "task_start"
    spec: EvalSpec
    plan: EvalPlan


class TaskEnd(_RunData, frozen=True):
    name: ClassVar[str] = "task_end"
    log: EvalLog


class SampleAttemptStart(_RunData, frozen=True):
    name: ClassVar[str] = "sample_attempt_start"
    sample_id: str
    attempt: int


class SampleAttemptEnd(_RunData, frozen=True):
    name: ClassVar[str] = "sample_attempt_end"
    sample_id: str
    attempt: int
    will_retry: bool
    error: EvalError | None = None


class SampleEnd(_RunData, frozen=True):
    name: ClassVar[str] = "sample_end"
    sample_id: str
    sample: EvalSample


class Message(SignalData, frozen=True):
    name: ClassVar[str] = "message"
    index: int
    message: ChatMessage


class CallMessage(SignalData, frozen=True):
    name: ClassVar[str] = "call_message"
    index: int
    message: JsonValue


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
    """Create Inspect's signals for one run, with one stream for each task and each sample."""

    producer: Producer
    run_id: str
    eval_set_id: str | None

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

    def task_start(self, spec: EvalSpec, plan: EvalPlan) -> Signal:
        data = TaskStart(eval_set_id=self.eval_set_id, run_id=self.run_id, eval_id=spec.eval_id, spec=spec, plan=plan)
        return self.signal(data.name, task_subject(spec.task_id), spec.created, data.to_json_values())

    def task_end(self, log: EvalLog) -> Signal:
        header = log.model_copy(update={"samples": None})
        # The log of a killed run has no completion time.
        time = header.stats.completed_at or header.stats.started_at or header.eval.created
        data = TaskEnd(eval_set_id=self.eval_set_id, run_id=self.run_id, eval_id=header.eval.eval_id, log=header)
        return self.signal(data.name, task_subject(header.eval.task_id), time, data.to_json_values())

    def sample_attempt_start(self, eval_id: str, sample_uuid: str, attempt: int, time: datetime.datetime) -> Signal:
        data = SampleAttemptStart(
            eval_set_id=self.eval_set_id, run_id=self.run_id, eval_id=eval_id, sample_id=sample_uuid, attempt=attempt
        )
        return self.signal(data.name, sample_subject(sample_uuid), time, data.to_json_values())

    def sample_attempt_end(
        self,
        eval_id: str,
        sample_uuid: str,
        attempt: int,
        will_retry: bool,
        error: EvalError | None,
        time: datetime.datetime,
    ) -> Signal:
        data = SampleAttemptEnd(
            eval_set_id=self.eval_set_id,
            run_id=self.run_id,
            eval_id=eval_id,
            sample_id=sample_uuid,
            attempt=attempt,
            will_retry=will_retry,
            error=error,
        )
        return self.signal(data.name, sample_subject(sample_uuid), time, data.to_json_values())

    def sample_end(self, eval_id: str, sample_uuid: str, sample: EvalSample) -> Signal:
        # A retried sample keeps events of its failed attempts in `error_retries`. Their provider calls
        # refer to text in the sample's attachments, so resolve the attachments before dropping them.
        resolved = resolve_sample_attachments(sample.model_copy(update={"events": [], "events_data": None}), "full")
        data = SampleEnd(
            eval_set_id=self.eval_set_id,
            run_id=self.run_id,
            eval_id=eval_id,
            sample_id=sample_uuid,
            sample=resolved.model_copy(update={"attachments": {}}),
        )
        # A sample logged before Inspect 0.3.154 has no `completed_at`.
        time = sample.completed_at or (sample.events[-1].timestamp if sample.events else sample.started_at)
        if time is None:
            raise ValueError(f"sample {sample_uuid} has no completion time, start time or events")
        return self.signal(data.name, sample_subject(sample_uuid), time, data.to_json_values())


class _HeldReport(NamedTuple):
    event: Event
    data: dict[str, JsonValue]


class SampleEvents:
    """Convert one sample's events to signals.

    Inspect reports an event when it is recorded and each time it changes. `signals` returns a signal
    for the first report and for the completion. It holds the reports in between, and `unfinished`
    returns the last held report of each event that never completed.

    Each conversation message becomes one `message` signal. A message keeps its index across the
    sample's attempts. Call `new_attempt` when an attempt starts.
    """

    def __init__(self, signals: InspectSignals, sample_uuid: str, log_images: bool = True) -> None:
        self._signals = signals
        self._subject = sample_subject(sample_uuid)
        self._log_images = log_images
        self._messages = MessagePoolIndex()
        self._calls = CallPoolIndex()
        self._written_digest_by_event_uuid: dict[str, bytes] = {}
        self._held_by_event_uuid: dict[str, _HeldReport] = {}

    def new_attempt(self) -> None:
        self._written_digest_by_event_uuid, self._held_by_event_uuid = {}, {}

    def _json(self, data: dict[str, JsonValue]) -> dict[str, JsonValue]:
        return data if self._log_images else {key: without_images(value) for key, value in data.items()}

    def _event_signal(self, event: Event, data: dict[str, JsonValue]) -> Signal:
        # `originid` is Inspect's id for the event. Two reports of one event share it, and a consumer keeps the later.
        return self._signals.signal(event.event, self._subject, event.timestamp, data, originid=event.uuid)

    def _condensed(self, event: ModelEvent, out: list[Signal]) -> ModelEvent:
        """Return the model event with its messages replaced by indexes. Append a signal to `out` for each new message."""

        def send(data: Message | CallMessage) -> int:
            values = self._json(data.to_json_values())
            out.append(self._signals.signal(data.name, self._subject, event.timestamp, values))
            return data.index

        return condense_model_event_with_indices(
            event,
            messages=self._messages,
            calls=self._calls,
            walk_message=lambda message: message,
            walk_call_message=lambda message: message,
            add_message=lambda _hash, message: send(Message(index=self._messages.size, message=message)),
            add_call=lambda _hash, message: send(CallMessage(index=self._calls.size, message=message)),
        )

    def signals(self, event: Event) -> list[Signal]:
        """Return the signals for one report of an event: its new messages, then the event."""
        out: list[Signal] = []
        if isinstance(event, ModelEvent):
            event = self._condensed(event, out)
        if event.uuid is None:
            raise ValueError("an event has no uuid: the log was written before Inspect 0.3.113")
        data = self._json(jsonable(event))
        digest = hashlib.blake2b(json.dumps(data, sort_keys=True).encode(), digest_size=16).digest()
        same_as_last_written = self._written_digest_by_event_uuid.get(event.uuid) == digest
        report_in_between = bool(event.pending) and event.uuid in self._written_digest_by_event_uuid
        if same_as_last_written:
            self._held_by_event_uuid.pop(event.uuid, None)
        elif report_in_between:
            self._held_by_event_uuid[event.uuid] = _HeldReport(event, data)
        else:
            self._held_by_event_uuid.pop(event.uuid, None)
            self._written_digest_by_event_uuid[event.uuid] = digest
            out.append(self._event_signal(event, data))
        return out

    def unfinished(self) -> list[Signal]:
        """Return the last held report of each event that never completed. Call it when an attempt ends."""
        held, self._held_by_event_uuid = self._held_by_event_uuid, {}
        return [self._event_signal(report.event, report.data) for report in held.values()]
