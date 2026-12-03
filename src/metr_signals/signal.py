"""Signals, as the event spec defines them: https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit"""

from __future__ import annotations

import datetime
import json
import math
import re
import uuid
from collections import defaultdict
from typing import Any

from metr_signals import _signal_model

DEFAULT_COMPARTMENT = "default"
_ID_NAMESPACE = uuid.UUID("5d0e7c1e-3f0a-4a57-9a56-2f1d1c3c8a10")
_NUMBER_DOUBLE = "$numberDouble"
_NON_FINITE = {"NaN": math.nan, "Infinity": math.inf, "-Infinity": -math.inf}
_LONE_SURROGATE = re.compile("[\ud800-\udfff]")


class Signal(_signal_model.Signal):
    """The attributes `signal.openapi.yaml` defines (`just generate` writes the model from it), and their JSON form."""

    def to_json(self) -> str:
        """One line of strict JSON. Raises `ValueError` or `TypeError` if `data` holds what JSON cannot.

        Half of a surrogate pair on its own (a tool can return one) cannot be UTF-8, so a signal
        holding one is written with `\\u` escapes.
        """
        attributes = self.model_dump(exclude_none=True)
        line = json.dumps(attributes, allow_nan=False, separators=(",", ":"), ensure_ascii=False)
        if _LONE_SURROGATE.search(line):
            line = json.dumps(attributes, allow_nan=False, separators=(",", ":"), ensure_ascii=True)
        return line

    @classmethod
    def from_json(cls, line: str | bytes) -> Signal:
        # Python's parser, because pydantic's refuses the escape of half a surrogate pair.
        return cls.model_validate(json.loads(line))


def encode_data(value: Any) -> Any:
    """`value` as strict JSON can hold it: NaN and the infinities become `{"$numberDouble": "NaN"}`.

    The form is MongoDB's Extended JSON. `decode_data` turns it back.
    """
    if isinstance(value, float) and not math.isfinite(value):
        return {_NUMBER_DOUBLE: "NaN" if math.isnan(value) else "Infinity" if value > 0 else "-Infinity"}
    if isinstance(value, dict):
        return {key: encode_data(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [encode_data(item) for item in value]
    return value


def decode_data(value: Any) -> Any:
    if isinstance(value, dict):
        number = value.get(_NUMBER_DOUBLE)
        if len(value) == 1 and isinstance(number, str) and number in _NON_FINITE:
            return _NON_FINITE[number]
        return {key: decode_data(item) for key, item in value.items()}
    if isinstance(value, list):
        return [decode_data(item) for item in value]
    return value


class Producer:
    """Mints the signals one producer sends in one run: a numbered stream for each `source`.

    `source_start` is the part of every `source` a credential can vouch for (a Hawk runner's is
    `/runner/<job>/<run>`), and `job` is the Hawk job the signals belong to, if any.
    """

    def __init__(self, source_start: str, job: str | None = None) -> None:
        self.source_start = source_start
        self.job = job
        self._sent: defaultdict[str, int] = defaultdict(int)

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
        if isinstance(time, datetime.datetime) and time.utcoffset() is None:
            raise ValueError("a signal's time needs a UTC offset: RFC 3339 has no local time")
        source = f"{self.source_start}/{stream}"
        self._sent[source] += 1
        sequence = f"{self._sent[source]:010d}"
        return Signal(
            # The same source and number always give the same id, so a signal written twice is one signal.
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
