"""Signals, as the event spec defines them: https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit"""

from __future__ import annotations

import datetime
import json
import math
import re
import uuid
from collections import defaultdict

from pydantic import JsonValue

from metr_signals import _signal_model

DEFAULT_COMPARTMENT = "default"
_ID_NAMESPACE = uuid.UUID("5d0e7c1e-3f0a-4a57-9a56-2f1d1c3c8a10")
_NUMBER_DOUBLE = "$numberDouble"
_NON_FINITE = {"NaN": math.nan, "Infinity": math.inf, "-Infinity": -math.inf}
_LONE_SURROGATE = re.compile("[\ud800-\udfff]")


class Signal(_signal_model.Signal):
    """The model generated from `signal.openapi.yaml`, with its JSON form."""

    def to_json(self) -> str:
        """Return the signal as one line of strict JSON.

        Raise `ValueError` or `TypeError` if `data` holds a value JSON cannot represent.
        """
        attributes = self.model_dump(exclude_none=True)
        line = json.dumps(attributes, allow_nan=False, separators=(",", ":"), ensure_ascii=False)
        # A tool can return a lone surrogate, which UTF-8 cannot encode. Write such a line with `\u` escapes.
        if _LONE_SURROGATE.search(line):
            line = json.dumps(attributes, allow_nan=False, separators=(",", ":"), ensure_ascii=True)
        return line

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

    `source_prefix` is the part of every `source` that the producer's credential vouches for
    (`/runner/<job>/<run>` for a Hawk runner). `job` is the Hawk job the signals belong to, if any.
    """

    def __init__(self, source_prefix: str, job: str | None = None) -> None:
        self.source_prefix = source_prefix
        self.job = job
        self._count_by_source: defaultdict[str, int] = defaultdict(int)

    def signal(
        self,
        type: str,
        stream: str,
        time: datetime.datetime | str,
        data: dict[str, JsonValue],
        *,
        subject: str | None = None,
        dataschema: str | None = None,
        originid: str | None = None,
    ) -> Signal:
        """Return the next signal of the stream `<source_prefix>/<stream>`."""
        if isinstance(time, datetime.datetime) and time.utcoffset() is None:
            raise ValueError("a signal's time needs a UTC offset: RFC 3339 has no local time")
        source = f"{self.source_prefix}/{stream}"
        self._count_by_source[source] += 1
        sequence = f"{self._count_by_source[source]:010d}"
        return Signal(
            # The id is derived from source and sequence, so a signal written twice has one id.
            id=str(uuid.uuid5(_ID_NAMESPACE, f"{source}|{sequence}")),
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
