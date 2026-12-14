import json
import subprocess
import sys
from pathlib import Path
from zipfile import ZipFile

from inspect_ai.log import read_eval_log, write_eval_log


def test_check_fails_a_log_that_differs_or_cannot_be_converted(scripted_log: Path, tmp_path: Path) -> None:
    log, literal_log, old_log = read_eval_log(str(scripted_log)), tmp_path / "literal.eval", tmp_path / "old.eval"
    samples = log.samples or []
    # A literal that reads back as a number: the README's limit.
    samples[0].metadata = {"x": {"$numberDouble": "NaN"}}
    write_eval_log(log, str(literal_log))
    # Inspect before 0.3.113 wrote events without a uuid. Timelines are removed because they refer to events by uuid.
    for sample in samples:
        sample.timelines = None
        for event in sample.events:
            event.uuid = None
    write_eval_log(log, str(old_log))
    missing, empty = tmp_path / "missing.eval", tmp_path / "empty.eval"
    ZipFile(empty, "w").close()
    with ZipFile(scripted_log) as source, ZipFile(missing, "w") as output:
        for name in source.namelist():
            if name != f"samples/{samples[0].id}_epoch_{samples[0].epoch}.json":
                output.writestr(name, source.read(name))

    check = [Path(sys.executable).parent / "metr-signals", "check"]
    subprocess.run([*check, scripted_log], check=True)
    logs = [empty, missing, literal_log, old_log, scripted_log]
    result = subprocess.run([*check, *logs], capture_output=True, check=False)
    bad, partial, literal, old, good = map(json.loads, result.stdout.splitlines())
    assert result.returncode == 1 and bad["file"] == empty.name and bad["error"]
    assert (partial["samples"], partial["failed_samples"]) == (6, 1) and partial["errors"]
    assert (good["samples"], good["differing_samples"], good["failed_samples"]) == (6, 0, 0)
    assert good["header_differing_paths"] == {} and literal["differing_paths"] == {"/metadata/x": 1}
    assert old["failed_samples"] == 6 and next(iter(old["errors"])).startswith("ValueError: an event has no uuid")
