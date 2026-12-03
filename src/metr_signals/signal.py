"""A signal, and what any producer needs to make one. Nothing here imports Inspect.

A signal is a CloudEvents 1.0 event: the same attributes for every producer, around `data` in
the producer's own format. What each attribute means is METR's event spec ("Event spec: every
signal is a CloudEvent"); this module is that spec as a type.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import math
import re
import uuid
from collections import defaultdict
from collections.abc import Collection
from typing import Any, Literal

import pydantic

ID_NAMESPACE = uuid.UUID("5d0e7c1e-3f0a-4a57-9a56-2f1d1c3c8a10")
DEFAULT_COMPARTMENT = "default"
NUMBER_DOUBLE = "$numberDouble"
_NON_FINITE = {"NaN": math.nan, "Infinity": math.inf, "-Infinity": -math.inf}
_SURROGATE = re.compile("[\ud800-\udfff]")


class Signal(pydantic.BaseModel):
    specversion: Literal["1.0"] = "1.0"
    id: str
    source: str
    sequence: str
    type: str
    time: str
    compartment: str
    dataschema: str | None = None
    subject: str | None = None
    job: str | None = None
    originid: str | None = None
    causationid: str | None = None
    dataref: str | None = None
    datasha256: str | None = None
    data: dict[str, Any] | None = None

    def to_json(self) -> str:
        """One line of strict JSON: the spec's form over HTTP, and a line of a signals file.

        The line is always text UTF-8 can hold. Half of a surrogate pair on its own (a tool can
        return one) cannot be UTF-8, so a signal holding one is written with `\\u` escapes.
        """
        return _strict_json(self.model_dump(exclude_none=True))

    @classmethod
    def from_json(cls, line: str | bytes) -> Signal:
        # Python's parser, not pydantic's, which refuses the escape of half a surrogate pair.
        return cls.model_validate(json.loads(line))

    def data_bytes(self) -> bytes:
        """`data` alone as JSON: what goes to storage when the signal is too big for its destination."""
        return _strict_json(self.data).encode()

    def without_data(self, dataref: str, data_bytes: bytes, keep: Collection[str] = ()) -> Signal:
        """The signal as it travels when `data_bytes`, what its `data_bytes()` returns, is in storage at `dataref`.

        Of `data` it carries only the fields named in `keep`, the ones a consumer filters on. A
        signal with a `dataref` never has all of its `data`.
        """
        kept = {field: value for field, value in (self.data or {}).items() if field in keep}
        return self.model_copy(
            update={"data": kept or None, "dataref": dataref, "datasha256": hashlib.sha256(data_bytes).hexdigest()}
        )

    def with_data(self, data_bytes: bytes) -> Signal:
        """The signal whole again, with the `data` fetched from `dataref`, once it is seen to be what was stored."""
        if hashlib.sha256(data_bytes).hexdigest() != self.datasha256:
            raise ValueError(f"the data at {self.dataref} is not the one signal {self.id} was sent with")
        return self.model_copy(update={"data": json.loads(data_bytes), "dataref": None, "datasha256": None})


def _strict_json(value: Any) -> str:
    text = json.dumps(value, allow_nan=False, separators=(",", ":"), ensure_ascii=False)
    if _SURROGATE.search(text):
        text = json.dumps(value, allow_nan=False, separators=(",", ":"), ensure_ascii=True)
    return text


def encode_data(value: Any) -> Any:
    """`value` as JSON can hold it: NaN and the infinities become `{"$numberDouble": "NaN"}`.

    The form is MongoDB's Extended JSON. `decode_data` turns it back.
    """
    if isinstance(value, float) and not math.isfinite(value):
        return {NUMBER_DOUBLE: "NaN" if math.isnan(value) else ("Infinity" if value > 0 else "-Infinity")}
    if isinstance(value, dict):
        return {key: encode_data(item) for key, item in value.items()}
    if isinstance(value, list):
        return [encode_data(item) for item in value]
    return value


def decode_data(value: Any) -> Any:
    if isinstance(value, dict):
        number = value.get(NUMBER_DOUBLE)
        if len(value) == 1 and isinstance(number, str) and number in _NON_FINITE:
            return _NON_FINITE[number]
        return {key: decode_data(item) for key, item in value.items()}
    if isinstance(value, list):
        return [decode_data(item) for item in value]
    return value


class Producer:
    """Stamps and numbers what one producer sends in one run: a numbered stream per `source`.

    `source_start` is the part of every `source` that says who is publishing, the part a
    credential can vouch for (a Hawk runner's is `/runner/<job>/<run>`). `job` is the Hawk job
    the signals belong to, if any. A signal is kept in exactly one compartment, almost always
    `default`, and who may read it is worked out when it is read.
    """

    def __init__(self, source_start: str, job: str | None = None) -> None:
        self.source_start = source_start
        self.job = job
        self._next: defaultdict[str, int] = defaultdict(int)

    def signal(
        self,
        type: str,
        stream: str,
        time: datetime.datetime | str,
        data: dict[str, Any],
        *,
        subject: str | None = None,
        dataschema: str | None = None,
        originid: str | None = None,
    ) -> Signal:
        source = f"{self.source_start}/{stream}"
        self._next[source] += 1
        sequence = f"{self._next[source]:010d}"
        return Signal(
            # The same source and number always give the same id, so a signal written twice is one signal.
            id=str(uuid.uuid5(ID_NAMESPACE, f"{source}|{sequence}")),
            source=source,
            sequence=sequence,
            type=type,
            time=time if isinstance(time, str) else time.isoformat(),
            compartment=DEFAULT_COMPARTMENT,
            dataschema=dataschema,
            subject=subject,
            job=self.job,
            originid=originid,
            data=encode_data(data),
        )
