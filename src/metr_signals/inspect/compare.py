"""Compare two Inspect logs as Inspect reads them."""

from __future__ import annotations

import math
from collections import Counter
from pathlib import Path
from typing import Any, TypedDict

from inspect_ai.log import read_eval_log

from metr_signals.inspect.produce import jsonable_python


class _Missing:
    """Stands for a key one side lacks. An object of its own, so no value a log holds can equal it."""

    def __repr__(self) -> str:
        return "<missing>"


MISSING = _Missing()


class Differing(TypedDict):
    """One path where two logs differ: how often, and the first pair of values."""

    count: int
    original: str
    rebuilt: str


def differences(a: Any, b: Any, path: str = "") -> list[tuple[str, Any, Any]]:
    """Every place two JSON values differ, as (path, a, b). List indexes are written as []."""
    if isinstance(a, dict) and isinstance(b, dict):
        return [
            difference
            for key in a.keys() | b.keys()
            for difference in differences(a.get(key, MISSING), b.get(key, MISSING), f"{path}.{key}" if path else key)
        ]
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            return [(f"{path}[] length", len(a), len(b))]
        return [difference for x, y in zip(a, b) for difference in differences(x, y, f"{path}[]")]
    both_nan = isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b)
    return [] if a == b or both_nan else [(path, a, b)]


def _summary(found: list[tuple[str, Any, Any]]) -> dict[str, Differing]:
    counts = Counter(path for path, _, _ in found)
    first = {path: (a, b) for path, a, b in reversed(found)}
    return {
        path: Differing(count=count, original=str(first[path][0])[:160], rebuilt=str(first[path][1])[:160])
        for path, count in counts.most_common()
    }


def _as_read(path: Path) -> dict[str, Any]:
    log: dict[str, Any] = jsonable_python(read_eval_log(str(path), resolve_attachments=True))
    log["samples"] = {f"{sample['id']}/{sample['epoch']}": sample for sample in log.get("samples") or []}
    return log


def compare_meaning(original: Path, rebuilt: Path) -> dict[str, Differing]:
    """Where the two logs differ as Inspect reads them: samples matched by id and epoch, events by position."""
    return _summary(differences(_as_read(original), _as_read(rebuilt)))
