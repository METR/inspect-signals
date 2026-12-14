"""Signals, as the event spec defines them: https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit"""

from __future__ import annotations

import json
import math
import uuid
from collections import Counter
from dataclasses import dataclass, field

from pydantic import AwareDatetime, FiniteFloat, JsonValue, TypeAdapter
from pydantic_core import to_jsonable_python

from metr_signals._signal_model import Signal as _GeneratedSignal

_finite_float = TypeAdapter(FiniteFloat).validate_python
_NUMBER_DOUBLE = "$numberDouble"
_NON_FINITE = {"NaN": math.nan, "Infinity": math.inf, "-Infinity": -math.inf}


def _encode_non_finite(value: JsonValue | dict[object, JsonValue]) -> JsonValue:
    """Return `value` with NaN and the infinities replaced by `{"$numberDouble": "NaN"}`, MongoDB Extended JSON's form."""
    if isinstance(value, float) and not math.isfinite(value):
        return {_NUMBER_DOUBLE: "NaN" if math.isnan(value) else "Infinity" if value > 0 else "-Infinity"}
    if isinstance(value, dict):
        encoded: dict[str, JsonValue] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("JSON object keys must be strings")
            encoded[key] = _encode_non_finite(item)
        return encoded
    if isinstance(value, (list, tuple)):
        return [_encode_non_finite(item) for item in value]
    return value


def _decode_non_finite(value: dict[str, JsonValue]) -> JsonValue:
    """Return the float that `{"$numberDouble": ...}` stands for. Return any other JSON object as it is."""
    number = value.get(_NUMBER_DOUBLE)
    if len(value) == 1 and isinstance(number, str) and number in _NON_FINITE:
        return _NON_FINITE[number]
    return value


class Signal(_GeneratedSignal):
    """A signal. `signal.openapi.yaml` defines its attributes; this class adds the JSON encoding.

    In memory `data` holds NaN and the infinities as floats. A JSON line holds each as `{"$numberDouble": "NaN"}`.
    """

    def to_json(self) -> str:
        """Return the signal as one line of strict JSON in ASCII."""
        attributes = _encode_non_finite(self.model_dump(exclude_none=True))
        return json.dumps(attributes, default=to_jsonable_python, allow_nan=False, separators=(",", ":"))

    @classmethod
    def from_json(cls, line: str | bytes) -> Signal:
        # `json.loads` accepts the escape of a lone surrogate. pydantic's JSON parser rejects it.
        return cls.model_validate(
            json.loads(line, object_hook=_decode_non_finite, parse_constant=_finite_float, parse_float=_finite_float)
        )


@dataclass
class Producer:
    """Create signals for one producer, numbering them from 1 within each `source`.

    `source_prefix` starts every `source`: what the producer's credential vouches for, then an id
    that is new each time the producer starts (a Hawk runner's is `/runner/<job>/<run>`). `job` is
    the Hawk job the signals belong to, if any.
    """

    source_prefix: str
    job: str | None = None
    _count_by_source: Counter[str] = field(default_factory=Counter[str], init=False)

    def signal(
        self,
        type: str,
        stream: str,
        time: AwareDatetime,
        data: dict[str, JsonValue],
        *,
        subject: str | None = None,
        dataschema: str | None = None,
        originid: str | None = None,
    ) -> Signal:
        """Return the next signal of the stream `<source_prefix>/<stream>`."""
        source = f"{self.source_prefix}/{stream}"
        number = self._count_by_source[source] + 1
        sequence = f"{number:010d}"
        signal = Signal(
            specversion="1.0",
            # The id is derived from source and sequence, so a signal written twice has one id.
            id=uuid.uuid5(uuid.NAMESPACE_URL, f"{source}#{sequence}"),
            source=source,
            sequence=sequence,
            type=type,
            time=time,
            compartment="default",
            dataschema=dataschema,
            subject=subject,
            job=self.job,
            originid=originid,
            data=data,
        )
        self._count_by_source[source] = number
        return signal
