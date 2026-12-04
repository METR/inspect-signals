"""Compare two Inspect logs as Inspect reads them. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import json
import re
from collections import Counter
from pathlib import Path

import jsonpatch
from inspect_ai.log import read_eval_log
from pydantic import JsonValue

from metr_signals.inspect.produce import jsonable

_LIST_INDEX = re.compile(r"/\d+(?=/|$)")


def differing_paths(original: JsonValue, rebuilt: JsonValue) -> Counter[str]:
    """Count the JSON Patch operations that turn `original` into `rebuilt`, by path with each list index written `[]`."""
    # Equal values are the usual case, and `make_patch` is slow on large ones.
    if json.dumps(original, sort_keys=True) == json.dumps(rebuilt, sort_keys=True):
        return Counter()
    return Counter(_LIST_INDEX.sub("/[]", operation["path"]) for operation in jsonpatch.make_patch(original, rebuilt))


def _read_log_json(path: Path) -> dict[str, JsonValue]:
    log = read_eval_log(str(path), resolve_attachments=True)
    return {**jsonable(log), "samples": {f"{s.id} epoch {s.epoch}": jsonable(s) for s in log.samples or []}}


def compare_logs(original: Path, rebuilt: Path) -> Counter[str]:
    """Return the paths where two logs differ as Inspect reads them. Samples are matched by id and epoch, events by position."""
    return differing_paths(_read_log_json(original), _read_log_json(rebuilt))
