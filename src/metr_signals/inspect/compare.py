"""Compare two Inspect logs as Inspect reads them."""

from __future__ import annotations

import math
from collections import Counter
from pathlib import Path
from typing import NamedTuple, TypedDict

from inspect_ai.log import read_eval_log
from pydantic import JsonValue

from metr_signals.inspect.produce import jsonable_python


class _Missing:
    """Marks a key that one side lacks. It has its own type so that it equals no JSON value."""

    def __repr__(self) -> str:
        return "<missing>"


MISSING = _Missing()


class Difference(NamedTuple):
    path: str
    original: JsonValue | _Missing
    rebuilt: JsonValue | _Missing


class Differing(TypedDict):
    """A path where two logs differ: how many times, and the first pair of values."""

    count: int
    original: str
    rebuilt: str


def differences(a: JsonValue | _Missing, b: JsonValue | _Missing, path: str = "") -> list[Difference]:
    """Return every place where two JSON values differ. A list index is written as `[]` in the path."""
    if isinstance(a, dict) and isinstance(b, dict):
        return [
            difference
            for key in a.keys() | b.keys()
            for difference in differences(a.get(key, MISSING), b.get(key, MISSING), f"{path}.{key}" if path else key)
        ]
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            return [Difference(f"{path}[] length", len(a), len(b))]
        return [difference for x, y in zip(a, b) for difference in differences(x, y, f"{path}[]")]
    both_nan = isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b)
    return [] if a == b or both_nan else [Difference(path, a, b)]


def _summary(found: list[Difference]) -> dict[str, Differing]:
    counts = Counter(difference.path for difference in found)
    first_by_path = {difference.path: difference for difference in reversed(found)}
    return {
        path: Differing(
            count=count,
            original=str(first_by_path[path].original)[:160],
            rebuilt=str(first_by_path[path].rebuilt)[:160],
        )
        for path, count in counts.most_common()
    }


def _as_read(path: Path) -> dict[str, JsonValue]:
    log = read_eval_log(str(path), resolve_attachments=True)
    as_json = jsonable_python(log)
    as_json["samples"] = {f"{sample.id}/{sample.epoch}": jsonable_python(sample) for sample in log.samples or []}
    return as_json


def compare_meaning(original: Path, rebuilt: Path) -> dict[str, Differing]:
    """Return where two logs differ as Inspect reads them. Samples are matched by id and epoch, events by position."""
    return _summary(differences(_as_read(original), _as_read(rebuilt)))
