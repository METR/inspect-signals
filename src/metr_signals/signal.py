"""Signals, as the event spec defines them: https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit"""

from __future__ import annotations

import datetime
import json
import math
import uuid
from collections import defaultdict

from pydantic import JsonValue
from pydantic_core import to_jsonable_python

from metr_signals._signal_model import Signal as _GeneratedSignal

_DEFAULT_COMPARTMENT = "default"
_NUMBER_DOUBLE = "$numberDouble"
_NON_FINITE = {"NaN": math.nan, "Infinity": math.inf, "-Infinity": -math.inf}


class Signal(_GeneratedSignal):
    """A signal. `signal.openapi.yaml` defines its attributes; this class adds the JSON encoding."""

    def to_json(self) -> str:
        """Return the signal as one line of strict JSON in ASCII.

        Raise `ValueError` if `data` holds a NaN or an infinity that `encode_data` has not replaced.
        """
        attributes = self.model_dump(exclude_none=True)
        return json.dumps(attributes, default=to_jsonable_python, allow_nan=False, separators=(",", ":"))

    @classmethod
    def from_json(cls, line: str | bytes) -> Signal:
        # `json.loads` accepts the escape of a lone surrogate. pydantic's JSON parser rejects it.
        return cls.model_validate(json.loads(line))


def _encode_value(value: JsonValue) -> JsonValue:
    if isinstance(value, float) and not math.isfinite(value):
        return {_NUMBER_DOUBLE: "NaN" if math.isnan(value) else "Infinity" if value > 0 else "-Infinity"}
    if isinstance(value, dict):
        return {key: _encode_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encode_value(item) for item in value]
    return value


def _decode_value(value: JsonValue) -> JsonValue:
    if isinstance(value, dict):
        number = value.get(_NUMBER_DOUBLE)
        if len(value) == 1 and isinstance(number, str) and number in _NON_FINITE:
            return _NON_FINITE[number]
        return {key: _decode_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_decode_value(item) for item in value]
    return value


def encode_data(data: dict[str, JsonValue]) -> dict[str, JsonValue]:
    """Return `data` with NaN and the infinities replaced by `{"$numberDouble": "NaN"}`, MongoDB Extended JSON's form."""
    return {key: _encode_value(value) for key, value in data.items()}


def decode_data(data: dict[str, JsonValue]) -> dict[str, JsonValue]:
    """Return `data` with each `{"$numberDouble": ...}` replaced by its float."""
    return {key: _decode_value(value) for key, value in data.items()}


class Producer:
    """Create signals for one producer, numbering them from 1 within each `source`.

    `source_prefix` starts every `source`: what the producer's credential vouches for, then an id
    that is new each time the producer starts (a Hawk runner's is `/runner/<job>/<run>`). `job` is
    the Hawk job the signals belong to, if any.
    """

    def __init__(self, source_prefix: str, job: str | None = None) -> None:
        self.source_prefix: str = source_prefix
        self.job: str | None = job
        self._count_by_source: defaultdict[str, int] = defaultdict(int)

    def signal(
        self,
        type: str,
        stream: str,
        time: datetime.datetime,
        data: dict[str, JsonValue],
        *,
        subject: str | None = None,
        dataschema: str | None = None,
        originid: str | None = None,
    ) -> Signal:
        """Return the next signal of the stream `<source_prefix>/<stream>`. `time` needs a UTC offset."""
        source = f"{self.source_prefix}/{stream}"
        self._count_by_source[source] += 1
        sequence = f"{self._count_by_source[source]:010d}"
        return Signal(
            specversion="1.0",
            # The id is derived from source and sequence, so a signal written twice has one id.
            id=uuid.uuid5(uuid.NAMESPACE_URL, f"{source}#{sequence}"),
            source=source,
            sequence=sequence,
            type=type,
            time=time,
            compartment=_DEFAULT_COMPARTMENT,
            dataschema=dataschema,
            subject=subject,
            job=self.job,
            originid=originid,
            data=encode_data(data),
        )
