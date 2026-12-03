"""The `metr-signals` command, run as a user runs it."""

import json
import subprocess
import sys
from pathlib import Path

from inspect_ai.log import read_eval_log, write_eval_log


def test_check_passes_a_log_and_fails_one_it_cannot_convert(kitchen_log: Path, tmp_path: Path) -> None:
    # A log from before Inspect gave events ids (or had timelines, which name events by id).
    old = read_eval_log(str(kitchen_log))
    for sample in old.samples or []:
        sample.timelines = None
        for event in sample.events:
            event.uuid = None
    write_eval_log(old, str(tmp_path / "old.eval"))
    check = [str(Path(sys.executable).parent / "metr-signals"), "check", str(kitchen_log)]

    assert subprocess.run(check, capture_output=True, check=False).returncode == 0
    both = subprocess.run([*check, str(tmp_path / "old.eval")], capture_output=True, text=True, check=False)
    good, bad = (json.loads(line) for line in both.stdout.splitlines())
    assert both.returncode == 1
    assert (good["samples"], good["samples_that_differ"], good["samples_that_failed"]) == (6, 0, 0)
    assert good["header_differing_paths"] == {} and bad["samples_that_failed"] == 6
    assert next(iter(bad["errors"])).startswith("ValueError: an event has no uuid")
