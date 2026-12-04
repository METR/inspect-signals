"""Copies the runner's signals directory into the eval set's log directory.

The signals package has only a local-directory exporter, so a Hawk runner's signals stay on the
pod's disk. This hook copies them to `<log dir>/signals/` so a test can read them. It copies at
every run end and again at eval-set end; each copy takes whole files, and a later copy replaces
an earlier one, so the last copy is the one that counts.
"""

from __future__ import annotations

import json
import logging
import os
import posixpath
import time
from pathlib import Path

import fsspec
from inspect_ai.hooks import EvalSetEnd, EvalSetStart, Hooks, RunEnd, hooks

logger = logging.getLogger(__name__)


def copy_signals(log_dir: str, when: str) -> None:
    source = os.environ.get("METR_SIGNALS_TO")
    if not source or not Path(source).is_dir():
        logger.warning("signals-e2e: nothing to copy at %s: METR_SIGNALS_TO=%r is not a directory", when, source)
        return
    target = posixpath.join(log_dir.rstrip("/"), "signals")
    filesystem, root = fsspec.core.url_to_fs(target)
    copied: dict[str, int] = {}
    for path in sorted(Path(source).glob("*.jsonl")):
        data = path.read_bytes()
        with filesystem.open(posixpath.join(root, path.name), "wb") as file:
            file.write(data)
        copied[path.name] = len(data)
    # Says which hook made each copy, and in what order, so the result shows the last one.
    note = {"when": when, "at": time.time(), "files": copied}
    with filesystem.open(posixpath.join(root, f"copied-{when}-{time.time_ns()}.json"), "w") as file:
        json.dump(note, file)
    logger.warning("signals-e2e: copied %d file(s), %d bytes, to %s at %s", len(copied), sum(copied.values()), target, when)


@hooks(name="signals_e2e_upload", description="Test only: copies the signals directory to the eval set's log directory.")
class UploadSignals(Hooks):
    def __init__(self) -> None:
        self._log_dir: str | None = os.environ.get("INSPECT_LOG_DIR")

    def enabled(self) -> bool:
        return "METR_SIGNALS_TO" in os.environ

    async def on_eval_set_start(self, data: EvalSetStart) -> None:
        self._log_dir = data.log_dir

    async def on_run_end(self, data: RunEnd) -> None:
        log_dir = self._log_dir or next((posixpath.dirname(log.location) for log in data.logs if log.location), None)
        if log_dir:
            self._log_dir = log_dir
            copy_signals(log_dir, "run-end")
        else:
            logger.warning("signals-e2e: no log directory known at run end")

    async def on_eval_set_end(self, data: EvalSetEnd) -> None:
        copy_signals(data.log_dir, "eval-set-end")
