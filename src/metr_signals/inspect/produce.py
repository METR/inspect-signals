"""Inspect's records as signals. The live hook and the converter of finished logs both build them here.

Every type is `org.metr.inspect.<name>.v1`; the README lists the names. A model event does not
repeat the conversation: its `input_refs` and `call.call_refs` are index ranges into the sample's
`message` and `call_message` signals, as in an .eval file, and `expand_events` puts them back.
"""

from __future__ import annotations

import dataclasses
import datetime
import hashlib
import json
import re
from typing import Any

import inspect_ai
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
# The Inspect release that wrote the `data`. The number in `type` changes only when a consumer would break.
DATASCHEMA = f"urn:metr:inspect:{inspect_ai.__version__}"

# What Inspect writes in place of an image when the eval's `log_images` is off, and its test for one.
IMAGE_REMOVED = "<base64-data-removed>"
_DATA_URI = re.compile(r"^data:[^,]*;base64,")

# Signals about a sample that are not transcript events.
NOT_EVENTS = {"message", "call_message", "sample_attempt_start", "sample_attempt_end", "sample_end"}


def name_of(signal: Signal) -> str:
    """The `<name>` in a signal's `type`."""
    return signal.type.removeprefix(TYPE_PREFIX).removesuffix(TYPE_VERSION)


def jsonable_python(value: Any) -> Any:
    """An Inspect object as plain JSON values, the way Inspect writes a log: fields that are None left out."""
    return to_jsonable_python(value, exclude_none=True, fallback=lambda _: None)


def without_images(value: Any) -> Any:
    """`value` with every base64 data URI replaced by what Inspect logs when `log_images` is off.

    Inspect leaves a data URI that is plain text (a tool's text result, metadata); this replaces those too.
    """
    if isinstance(value, str):
        return IMAGE_REMOVED if _DATA_URI.match(value) else value
    if isinstance(value, list):
        return [without_images(item) for item in value]
    if isinstance(value, dict):
        return {key: without_images(item) for key, item in value.items()}
    return value


def runner_producer(job: str, run_id: str) -> Producer:
    """A run under a Hawk job. The Signal Stream holds a runner to a `source` that starts with its own job."""
    return Producer(f"/runner/{job}/{run_id}", job)


def local_producer(run_id: str) -> Producer:
    """A run that belongs to no Hawk job. Inspect makes the run id up, so a restarted run is a new producer."""
    return Producer(f"/inspect/{run_id}")


def log_producer(eval_id: str, job: str | None = None) -> Producer:
    """A finished log being converted: a producer of its own, the same for every conversion of that log."""
    return Producer(f"/log/{eval_id}", job)


def sample_subject(sample_uuid: str) -> str:
    return f"sample/{sample_uuid}"


def task_subject(task_id: str) -> str:
    """Inspect's task id, which stays the same when `eval_set()` retries the task (the eval id does not)."""
    return f"task/{task_id}"


@dataclasses.dataclass(frozen=True)
class InspectSignals:
    """Inspect's signals for one run through one producer: a stream for each sample and each task."""

    producer: Producer
    run_id: str
    eval_set_id: str | None

    def signal(
        self, name: str, subject: str, time: datetime.datetime | str, data: dict[str, Any], originid: str | None = None
    ) -> Signal:
        type = f"{TYPE_PREFIX}{name}{TYPE_VERSION}"
        return self.producer.signal(
            type, subject, time, data, subject=subject, dataschema=DATASCHEMA, originid=originid
        )

    def _with_ids(self, eval_id: str, **fields: Any) -> dict[str, Any]:
        """The ids Inspect gives every hook call, then the rest of what that hook is given."""
        ids = {"eval_set_id": self.eval_set_id, "run_id": self.run_id, "eval_id": eval_id}
        return jsonable_python({**ids, **fields})

    def task_start(self, spec: EvalSpec, plan: EvalPlan) -> Signal:
        data = self._with_ids(spec.eval_id, spec=spec, plan=plan)
        return self.signal("task_start", task_subject(spec.task_id), spec.created, data)

    def task_end(self, log: EvalLog) -> Signal:
        header = log.model_copy(update={"samples": None})
        # The log of a run that was killed has no completion time.
        time = header.stats.completed_at or header.stats.started_at or header.eval.created
        data = self._with_ids(header.eval.eval_id, log=header)
        return self.signal("task_end", task_subject(header.eval.task_id), time, data)

    def sample_attempt_start(self, eval_id: str, sample_uuid: str, attempt: int, time: datetime.datetime) -> Signal:
        data = self._with_ids(eval_id, sample_id=sample_uuid, attempt=attempt)
        return self.signal("sample_attempt_start", sample_subject(sample_uuid), time, data)

    def sample_attempt_end(
        self,
        eval_id: str,
        sample_uuid: str,
        attempt: int,
        will_retry: bool,
        error: EvalError | None,
        time: datetime.datetime,
    ) -> Signal:
        data = self._with_ids(eval_id, sample_id=sample_uuid, attempt=attempt, will_retry=will_retry, error=error)
        return self.signal("sample_attempt_end", sample_subject(sample_uuid), time, data)

    def sample_end(self, eval_id: str, sample: EvalSample) -> Signal:
        if sample.uuid is None:
            raise ValueError(f"sample {sample.id} epoch {sample.epoch} has no uuid: written before Inspect 0.3.70")
        # A retried sample keeps some events of its failed attempts under error_retries, and their
        # provider calls can still point at text held in the sample's attachments.
        whole = resolve_sample_attachments(sample.model_copy(update={"events": [], "events_data": None}), "full")
        data = self._with_ids(eval_id, sample_id=sample.uuid, sample=whole.model_copy(update={"attachments": {}}))
        time = sample.completed_at or (sample.events[-1].timestamp if sample.events else sample.started_at)
        if time is None:
            raise ValueError(f"sample {sample.uuid} has no completion time, start time or events")
        return self.signal("sample_end", sample_subject(sample.uuid), time, data)


class SampleEvents:
    """One sample's events as signals, with each message sent once under an index that holds across attempts.

    Inspect reports an event when it is recorded and again when it changes. `signals` writes the
    first report and the completion; a report in between (a model's output arriving as a stream)
    is held, and `unfinished` writes the last one held for an event that never completed.

    Each attempt is published whole: call `new_attempt` when one begins. A consumer takes a
    sample's events from its last attempt alone.
    """

    def __init__(self, signals: InspectSignals, sample_uuid: str, log_images: bool = True) -> None:
        self._signals = signals
        self._subject = sample_subject(sample_uuid)
        self._log_images = log_images
        self._messages = MessagePoolIndex()
        self._calls = CallPoolIndex()
        self._written: dict[str, bytes] = {}  # Inspect's event uuid -> digest of the `data` last written
        self._held: dict[str, dict[str, Any]] = {}  # event uuid -> in-progress `data` not written

    def new_attempt(self) -> None:
        self._written, self._held = {}, {}

    def _data(self, value: Any) -> Any:
        data = jsonable_python(value)
        return data if self._log_images else without_images(data)

    def _event_signal(self, data: dict[str, Any]) -> Signal:
        # `originid` is Inspect's own id for the event: the same event reported twice is two
        # signals with one originid, and a consumer keeps the later one.
        return self._signals.signal(data["event"], self._subject, data["timestamp"], data, originid=data["uuid"])

    def _condensed(self, event: ModelEvent, out: list[Signal]) -> ModelEvent:
        """The model event naming its messages by index, with a signal added to `out` for each new message."""

        def send(name: str, index: int, message: ChatMessage | JsonValue) -> int:
            data = {"index": index, "message": self._data(message)}
            out.append(self._signals.signal(name, self._subject, event.timestamp, data))
            return index

        return condense_model_event_with_indices(
            event,
            messages=self._messages,
            calls=self._calls,
            walk_message=lambda message: message,
            walk_call_message=lambda message: message,
            add_message=lambda _hash, message: send("message", self._messages.size, message),
            add_call=lambda _hash, message: send("call_message", self._calls.size, message),
        )

    def signals(self, event: Event) -> list[Signal]:
        """The signals for one report of an event: any messages it is the first to carry, then the event."""
        out: list[Signal] = []
        if isinstance(event, ModelEvent):
            event = self._condensed(event, out)
        data: dict[str, Any] = self._data(event)
        uuid = data.get("uuid")
        if uuid is None:
            raise ValueError("an event has no uuid: the log was written before Inspect 0.3.113")
        digest = hashlib.blake2b(json.dumps(data, sort_keys=True).encode(), digest_size=16).digest()
        if self._written.get(uuid) == digest:
            # Back to what was last written, so anything held since is out of date.
            self._held.pop(uuid, None)
        elif data.get("pending") and uuid in self._written:
            self._held[uuid] = data
        else:
            self._held.pop(uuid, None)
            self._written[uuid] = digest
            out.append(self._event_signal(data))
        return out

    def unfinished(self) -> list[Signal]:
        """The last report held for each event that never completed, for the end of an attempt."""
        held, self._held = self._held, {}
        return [self._event_signal(data) for data in held.values()]
