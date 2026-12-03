"""Compare two Inspect logs: what they mean when read, and what is stored inside the files."""

from __future__ import annotations

import json
import math
import zipfile
from collections import Counter
from pathlib import Path
from typing import Any, TypedDict

from inspect_ai.log import read_eval_log

from metr_signals.inspect.produce import jsonable_python

MISSING = "<missing>"


class Differing(TypedDict):
    """One path where two logs differ: how often, and the first pair of values."""

    count: int
    original: str
    rebuilt: str


class StoredDifferences(TypedDict):
    only_in_original: list[str]
    only_in_rebuilt: list[str]
    identical_members: int
    members_that_differ: dict[str, dict[str, Differing]]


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


def _by_sample(value: Any) -> Any:
    """A list of sample summaries keyed by sample id and epoch, because Inspect's own read and write reorders it."""
    if isinstance(value, list) and value and all(isinstance(v, dict) and "id" in v and "epoch" in v for v in value):
        return {f"{v['id']}/{v['epoch']}": v for v in value}
    return value


def compare_stored(original: Path, rebuilt: Path) -> StoredDifferences:
    """Where the JSON files inside the two logs differ, member by member."""
    with zipfile.ZipFile(original) as za, zipfile.ZipFile(rebuilt) as zb:
        names_a, names_b = set(za.namelist()), set(zb.namelist())
        report = StoredDifferences(
            only_in_original=sorted(names_a - names_b),
            only_in_rebuilt=sorted(names_b - names_a),
            identical_members=0,
            members_that_differ={},
        )
        for name in sorted(names_a & names_b):
            a, b = _by_sample(json.loads(za.read(name))), _by_sample(json.loads(zb.read(name)))
            if a == b:
                report["identical_members"] += 1
            else:
                report["members_that_differ"][name] = _summary(differences(a, b))
    return report
