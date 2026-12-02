"""The v0 signal format, and the one place an Inspect object becomes a signal.

A signal is a CloudEvents 1.0 event. `source` names one numbered stream: everything one writer
says about one sample (or one task) in one run, counted 1, 2, 3 by `sequence`. `subject` names
the sample or task itself, whichever stream is talking about it.

`data` is always an Inspect object dumped the way Inspect itself writes it to a log:

    org.metr.inspect.<event>.v1               one Inspect transcript event (tool, model, span_begin, ...)
    org.metr.inspect.message.v1               one conversation message, sent once per sample
    org.metr.inspect.call_message.v1          one message of a raw provider request, sent once
    org.metr.inspect.task_start.v1            what Inspect's on_task_start hook is given (spec, plan)
    org.metr.inspect.task_end.v1              what on_task_end is given (the log without samples)
    org.metr.inspect.sample_attempt_start.v1  what on_sample_attempt_start is given
    org.metr.inspect.sample_attempt_end.v1    what on_sample_attempt_end is given
    org.metr.inspect.sample_end.v1            what on_sample_end is given (the sample without events)

A model event does not repeat the conversation. Its `input_refs` and `call.call_refs` are index
ranges into the sample's `message` and `call_message` signals, the same encoding the .eval file
uses (`events_data`). `inspect_ai.log.expand_events` puts them back.

The live hook and the converter that reads a finished log both build signals through `Producer`
and `SampleEvents`, so they cannot disagree about the format.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import uuid
from collections import defaultdict
from typing import Any, Literal

import inspect_ai
import pydantic
from inspect_ai.event import Event, ModelEvent

# The one import from Inspect's private modules. Inspect's public `condense_events` builds a
# fresh pool on every call, so a hook using it re-serializes the whole conversation per model call.
from inspect_ai.event._pool_index import CallPoolIndex, MessagePoolIndex, condense_model_event_with_indices
from inspect_ai.log import EvalLog, EvalPlan, EvalSample, EvalSpec, resolve_sample_attachments
from inspect_ai.model import ChatMessage
from pydantic_core import to_jsonable_python

TYPE_PREFIX = "org.metr.inspect."
TYPE_VERSION = ".v1"
ID_NAMESPACE = uuid.UUID("5d0e7c1e-3f0a-4a57-9a56-2f1d1c3c8a10")


def jsonable_python(value: Any) -> Any:
    """An Inspect object as plain JSON values, the way Inspect writes a log: fields that are None left out."""
    return to_jsonable_python(value, exclude_none=True, fallback=lambda _value: None)


# Signals about a sample that are not transcript events.
NOT_EVENTS = {"message", "call_message", "sample_attempt_start", "sample_attempt_end", "sample_end"}


class Signal(pydantic.BaseModel):
    # Inspect writes NaN and infinity as JSON constants (a NaN score is common). Pydantic's
    # default would turn them into null.
    model_config = pydantic.ConfigDict(ser_json_inf_nan="constants")

    specversion: Literal["1.0"] = "1.0"
    id: str
    source: str
    type: str
    dataschema: str
    subject: str
    sequence: str
    time: str
    # Which read rule applies, in the words of CloudEvents' data classification extension.
    # "restricted": whoever may read the signal's `job`. "internal": any staff.
    dataclassification: Literal["restricted", "internal"]
    job: str | None = None
    originid: str | None = None
    data: dict[str, Any]

    @property
    def name(self) -> str:
        return self.type.removeprefix(TYPE_PREFIX).removesuffix(TYPE_VERSION)


# Says which Inspect release wrote the body. `type` changes only when a reader would break.
DATASCHEMA = f"urn:metr:inspect:{inspect_ai.__version__}"


def sample_subject(sample_uuid: str) -> str:
    return f"sample/{sample_uuid}"


def task_subject(task_id: str) -> str:
    """Inspect's task id, which stays the same when `eval_set()` retries the task (the eval id does not)."""
    return f"task/{task_id}"


def run_writer(run_id: str, prefix: str = "/inspect") -> str:
    """The start of every `source` one run of Inspect writes (one `eval()` or `eval_set()` call).

    `prefix` is the part a credential can vouch for. Hawk would pass `/runner/<job id>`, so an
    IAM policy can require a runner's sources to start with its own job id. Inspect makes the
    run id up itself, so nothing can check that part; it is there so a restarted runner never
    reuses a stream's numbers.
    """
    return f"{prefix}/{run_id}"


def log_writer(eval_id: str) -> str:
    """The start of every `source` of signals read back from a finished log.

    Different from the run's own, so the two never produce the same `id` for different bodies,
    and the same for every conversion of the same log.
    """
    return f"/log/{eval_id}"


class Producer:
    """Numbers and stamps the signals one writer sends, one numbered stream per sample or task."""

    def __init__(self, writer: str, run_id: str, eval_set_id: str | None) -> None:
        self.writer = writer
        self.run_id = run_id
        self.eval_set_id = eval_set_id
        self._next: defaultdict[str, int] = defaultdict(int)

    def signal(
        self,
        name: str,
        subject: str,
        time: datetime.datetime | str,
        data: dict[str, Any],
        originid: str | None = None,
    ) -> Signal:
        source = f"{self.writer}/{subject}"
        self._next[source] += 1
        sequence = f"{self._next[source]:010d}"
        return Signal(
            id=str(uuid.uuid5(ID_NAMESPACE, f"{source}|{sequence}")),
            source=source,
            type=f"{TYPE_PREFIX}{name}{TYPE_VERSION}",
            dataschema=DATASCHEMA,
            subject=subject,
            sequence=sequence,
            time=time if isinstance(time, str) else time.isoformat(),
            # The spec: a signal that belongs to no job is readable by any staff.
            dataclassification="restricted" if self.eval_set_id else "internal",
            job=self.eval_set_id,
            originid=originid,
            data=data,
        )

    def _hook_data(self, eval_id: str, **fields: Any) -> dict[str, Any]:
        """The ids Inspect gives every hook call, then the rest of what that hook is given."""
        ids = {"eval_set_id": self.eval_set_id, "run_id": self.run_id, "eval_id": eval_id}
        return jsonable_python({**ids, **fields})

    def task_start(self, spec: EvalSpec, plan: EvalPlan) -> Signal:
        data = self._hook_data(spec.eval_id, spec=spec, plan=plan)
        return self.signal("task_start", task_subject(spec.task_id), spec.created, data)

    def task_end(self, log: EvalLog) -> Signal:
        header = log.model_copy(update={"samples": None})
        data = self._hook_data(header.eval.eval_id, log=header)
        return self.signal("task_end", task_subject(header.eval.task_id), header.stats.completed_at, data)

    def sample_attempt_start(self, eval_id: str, sample_uuid: str, attempt: int, time: datetime.datetime) -> Signal:
        data = self._hook_data(eval_id, sample_id=sample_uuid, attempt=attempt)
        return self.signal("sample_attempt_start", sample_subject(sample_uuid), time, data)

    def sample_attempt_end(
        self, eval_id: str, sample_uuid: str, attempt: int, will_retry: bool, error: Any, time: datetime.datetime
    ) -> Signal:
        data = self._hook_data(eval_id, sample_id=sample_uuid, attempt=attempt, will_retry=will_retry, error=error)
        return self.signal("sample_attempt_end", sample_subject(sample_uuid), time, data)

    def sample_end(self, eval_id: str, sample: EvalSample, event_uuids: list[str] | None = None) -> Signal:
        """`event_uuids`, when given, is the order the sample's events have in the log."""
        if sample.uuid is None:
            raise ValueError(f"sample {sample.id} epoch {sample.epoch} has no uuid")
        # A retried sample keeps some events of its failed attempts under error_retries, and their
        # provider calls can still point at text held in the sample's attachments.
        without_events = resolve_sample_attachments(
            sample.model_copy(update={"events": [], "events_data": None}), "full"
        ).model_copy(update={"attachments": {}})
        data = self._hook_data(eval_id, sample_id=sample.uuid, sample=without_events)
        if event_uuids is not None:
            data["event_uuids"] = event_uuids
        time = sample.completed_at or (sample.events[-1].timestamp if sample.events else sample.started_at)
        if time is None:
            raise ValueError(f"sample {sample.uuid} has no completion time, start time or events")
        return self.signal("sample_end", sample_subject(sample.uuid), time, data)


class SampleEvents:
    """One sample: turns its events into signals, sending each message once.

    A `message` signal's `index` names that message within the sample, across attempts, so a
    store can keep messages under (sample, index) and a reader can fetch a model event's input
    with one range read.
    """

    def __init__(self, producer: Producer, sample_uuid: str) -> None:
        self._producer = producer
        self._subject = sample_subject(sample_uuid)
        self._messages = MessagePoolIndex()
        self._calls = CallPoolIndex()
        # Inspect event uuid -> digest of the body last sent for it
        self._sent: dict[str, bytes] = {}

    def signals(self, event: Event) -> list[Signal]:
        """The signals for one event: any messages it is the first to carry, then the event.

        Nothing if this exact body was the last one sent for the event (Inspect hands a hook
        some events more than once).
        """
        out: list[Signal] = []
        if isinstance(event, ModelEvent):
            time = event.timestamp

            def add_message(_hash: str, message: ChatMessage) -> int:
                index = self._messages.size
                data = {"index": index, "message": jsonable_python(message)}
                out.append(self._producer.signal("message", self._subject, time, data))
                return index

            def add_call_message(_hash: str, message: Any) -> int:
                index = self._calls.size
                data = {"index": index, "message": message}
                out.append(self._producer.signal("call_message", self._subject, time, data))
                return index

            event = condense_model_event_with_indices(
                event,
                messages=self._messages,
                calls=self._calls,
                walk_message=lambda message: message,
                walk_call_message=lambda message: message,
                add_message=add_message,
                add_call=add_call_message,
            )

        body = jsonable_python(event)
        digest = hashlib.blake2b(json.dumps(body, sort_keys=True).encode(), digest_size=16).digest()
        if self._sent.get(body["uuid"]) == digest:
            return out
        self._sent[body["uuid"]] = digest
        # `originid` is Inspect's own id for the event, so a reader can keep the latest signal for
        # each event without opening the body, which may be in S3.
        signal = self._producer.signal(body["event"], self._subject, body["timestamp"], body, originid=body["uuid"])
        out.append(signal)
        return out
