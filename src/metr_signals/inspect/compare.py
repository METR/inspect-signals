"""Compare two Inspect logs: what they mean when read, and what is stored inside the files."""

from __future__ import annotations

import json
import math
import zipfile
from collections import Counter
from pathlib import Path
from typing import Any

from inspect_ai.log import read_eval_log

from metr_signals.inspect.produce import jsonable_python

MISSING = "<missing>"


def differences(a: Any, b: Any, path: str = "") -> list[tuple[str, Any, Any]]:
    """Every place two JSON values differ, as (path, a, b). List indexes are written as []."""
    if isinstance(a, dict) and isinstance(b, dict):
        out: list[tuple[str, Any, Any]] = []
        for key in a.keys() | b.keys():
            out += differences(a.get(key, MISSING), b.get(key, MISSING), f"{path}.{key}" if path else str(key))
        return out
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            return [(f"{path}[] length", len(a), len(b))]
        return [d for x, y in zip(a, b) for d in differences(x, y, f"{path}[]")]
    both_nan = isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b)
    return [] if a == b or both_nan else [(path, a, b)]


def _summarise(diffs: list[tuple[str, Any, Any]]) -> dict[str, Any]:
    counts = Counter(path for path, _, _ in diffs)
    examples: dict[str, Any] = {}
    for path, a, b in diffs:
        examples.setdefault(path, {"original": str(a)[:160], "rebuilt": str(b)[:160]})
    return {path: {"count": n, **examples[path]} for path, n in counts.most_common()}


def _read(path: Path, ignore_event_order: bool) -> dict[str, Any]:
    log = jsonable_python(read_eval_log(str(path), resolve_attachments=True))
    samples = log.pop("samples", None) or []
    if ignore_event_order:
        for sample in samples:
            sample["events"] = {event["uuid"]: event for event in sample["events"]}
    log["samples"] = {f"{s['id']}/{s['epoch']}": s for s in samples}
    return log


def compare_meaning(original: Path, rebuilt: Path, ignore_event_order: bool = False) -> dict[str, Any]:
    """Differences between the two logs as Inspect reads them, samples matched by id and epoch.

    With `ignore_event_order`, a sample's events are matched by Inspect's event uuid instead of
    by position, for a producer that sends events in the order they finished.
    """
    return _summarise(differences(_read(original, ignore_event_order), _read(rebuilt, ignore_event_order)))


def _by_sample(value: Any) -> Any:
    """A list of sample summaries keyed by sample id and epoch, so the order samples are listed in is ignored.

    Inspect's own read-and-write reorders that list, so position says nothing about the content.
    """
    if isinstance(value, list) and value and all(isinstance(v, dict) and "id" in v and "epoch" in v for v in value):
        return {f"{v['id']}/{v['epoch']}": v for v in value}
    return value


def compare_stored(original: Path, rebuilt: Path) -> dict[str, Any]:
    """Differences between the JSON files inside the two logs, member by member."""
    with zipfile.ZipFile(original) as za, zipfile.ZipFile(rebuilt) as zb:
        names_a, names_b = set(za.namelist()), set(zb.namelist())
        report: dict[str, Any] = {
            "only_in_original": sorted(names_a - names_b),
            "only_in_rebuilt": sorted(names_b - names_a),
            "identical_members": 0,
            "members_that_differ": {},
        }
        for name in sorted(names_a & names_b):
            a, b = _by_sample(json.loads(za.read(name))), _by_sample(json.loads(zb.read(name)))
            if a == b:
                report["identical_members"] += 1
            else:
                report["members_that_differ"][name] = _summarise(differences(a, b))
    return report
