import json
import subprocess
import sys
from pathlib import Path

from inspect_ai.log import read_eval_log, write_eval_log


def test_check_passes_a_log_and_fails_one_that_differs_or_cannot_be_converted(
    kitchen_log: Path, tmp_path: Path
) -> None:
    log = read_eval_log(str(kitchen_log))
    samples = log.samples or []
    # A literal that reads back as a number: the README's limit.
    samples[0].metadata = {"x": {"$numberDouble": "NaN"}}
    write_eval_log(log, str(tmp_path / "literal.eval"))
    # Inspect before 0.3.113 wrote events without a uuid. Timelines are removed because they refer to events by uuid.
    for sample in samples:
        sample.timelines = None
        for event in sample.events:
            event.uuid = None
    write_eval_log(log, str(tmp_path / "old.eval"))
    check = [str(Path(sys.executable).parent / "metr-signals"), "check", str(kitchen_log)]

    assert subprocess.run(check, capture_output=True, check=False).returncode == 0
    all_three = subprocess.run(
        [*check, str(tmp_path / "literal.eval"), str(tmp_path / "old.eval")],
        capture_output=True,
        text=True,
        check=False,
    )
    good, literal, old = (json.loads(line) for line in all_three.stdout.splitlines())
    assert all_three.returncode == 1
    assert (good["samples"], good["differing_samples"], good["failed_samples"]) == (6, 0, 0)
    assert good["header_differing_paths"] == {} and literal["differing_paths"] == {"/metadata/x": 1}
    assert old["failed_samples"] == 6 and next(iter(old["errors"])).startswith("ValueError: an event has no uuid")
