"""The `metr-signals` command, run as a user runs it."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from inspect_ai.log import read_eval_log, write_eval_log

from metr_signals import open_exporter
from metr_signals.inspect import signals_from_log


def metr_signals(*arguments: str) -> subprocess.CompletedProcess[str]:
    command = [str(Path(sys.executable).parent / "metr-signals"), *arguments]
    return subprocess.run(command, capture_output=True, text=True, check=False)


def test_check_passes_a_log_and_fails_one_it_cannot_convert(kitchen_log: Path, tmp_path: Path) -> None:
    good = metr_signals("check", str(kitchen_log))
    report = json.loads(good.stdout)
    assert good.returncode == 0, good.stderr
    assert (report["samples"], report["samples_that_differ"], report["samples_that_failed"]) == (6, 0, 0)
    assert report["header_differing_paths"] == {} and report["signals_by_type"]["sample_end"] == 6

    # A log from before Inspect gave events ids (or had timelines, which name events by id).
    old = read_eval_log(str(kitchen_log))
    for sample in old.samples or []:
        sample.timelines = None
        for event in sample.events:
            event.uuid = None
    write_eval_log(old, str(tmp_path / "old.eval"))
    bad = metr_signals("check", str(kitchen_log), str(tmp_path / "old.eval"))
    reports = [json.loads(line) for line in bad.stdout.splitlines()]
    assert bad.returncode == 1 and [r["samples_that_failed"] for r in reports] == [0, 6]
    (error,) = reports[1]["errors"]
    assert error.startswith("ValueError: an event has no uuid")


def test_show_prints_a_line_for_each_signal(kitchen_log: Path, tmp_path: Path) -> None:
    signals = list(signals_from_log(kitchen_log))
    exporter = open_exporter(str(tmp_path))
    assert exporter.export(signals) == []
    exporter.shutdown()

    shown = metr_signals("show", str(tmp_path)).stdout.splitlines()

    assert len(shown) == len(signals)
    assert shown[0].split()[2] == "task_start" and sum(line.split()[2] == "sample_end" for line in shown) == 6
    assert any(line.split()[2:4] == ["tool", "shell_echo"] for line in shown)
