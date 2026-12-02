"""Real (scripted) evals with the hook on. No provider is called and nothing is mocked.

Each test runs Inspect, reads back the signals the hook wrote to a directory, and compares a
log rebuilt from those signals alone with the log Inspect wrote, events in order.
"""

from __future__ import annotations

import json
import os
import signal as os_signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from inspect_ai import eval as inspect_eval
from inspect_ai import eval_set
from inspect_ai.log import read_eval_log, write_eval_log
from inspect_ai.model import get_model

import metr_signals.inspect._registry  # noqa: F401  registers the hook when the package isn't installed
from metr_signals import Signal, read_signals
from metr_signals.inspect import check_log, log_from_signals, signals_from_log
from metr_signals.inspect.compare import compare_meaning, compare_stored
from metr_signals.inspect.produce import name_of
from tests import tasks

REPO = Path(__file__).parent.parent


def not_json(constant: str) -> None:
    raise AssertionError(f"{constant} in a signals file: not JSON")


def strict_lines(directory: Path) -> list[dict[str, object]]:
    """Every line of every signals file, parsed as strict JSON (Python's parser lets NaN through unless told)."""
    lines = [line for path in sorted(directory.glob("*.jsonl")) for line in path.read_text().splitlines()]
    return [json.loads(line, parse_constant=not_json) for line in lines]


def rebuilt_from(directory: Path, tmp_path: Path) -> Path:
    out = tmp_path / "from-live.eval"
    write_eval_log(log_from_signals(read_signals(directory)), str(out))
    return out


def no_gaps(signals: list[Signal]) -> None:
    for source in {s.source for s in signals}:
        numbers = [int(s.sequence) for s in signals if s.source == source]
        assert numbers == list(range(1, len(numbers) + 1)), source


@pytest.mark.parametrize(
    ("bounded", "message_limit"),
    [
        pytest.param(False, 14, id="plain"),
        # Hawk's runner setting, with one sample longer than the 100 events Inspect then keeps in memory.
        pytest.param(True, 400, id="bounded-long-sample"),
    ],
)
def test_a_log_survives_signals_from_the_file_and_from_the_live_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bounded: bool, message_limit: int
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    if bounded:
        monkeypatch.setenv("INSPECT_TRANSCRIPT_BOUNDED", "true")

    logs = inspect_eval(
        tasks.kitchen_task(message_limit),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
        log_realtime=True,
        log_model_api=True,
        retry_on_error=1,
    )
    original = Path(logs[0].location)
    assert logs[0].status == "success"

    # From the file: sample by sample through strict JSON, nothing lost.
    checked = check_log(original)
    assert checked["samples"] == 6
    assert checked["samples_that_differ"] == 0 and checked["samples_that_failed"] == 0
    assert checked["header_differing_paths"] == {}

    # From the file: the rebuilt .eval holds the same JSON as Inspect's own read-and-write of it.
    control = tmp_path / "control.eval"
    write_eval_log(read_eval_log(str(original), resolve_attachments=True), str(control))
    from_file = tmp_path / "from-file.eval"
    write_eval_log(log_from_signals(signals_from_log(original)), str(from_file))
    assert compare_meaning(original, from_file) == {}
    stored = compare_stored(control, from_file)
    assert stored["members_that_differ"] == {} and not stored["only_in_original"] and not stored["only_in_rebuilt"]

    # From the live run: the hook's signals alone rebuild the log, events in the same order.
    signals = read_signals(live)
    no_gaps(signals)
    assert {s.source.split("/")[1] for s in signals} == {"inspect"}
    assert {s.dataclassification for s in signals} == {"internal"} and not any(s.job for s in signals)
    assert compare_meaning(original, rebuilt_from(live, tmp_path)) == {}

    # An event is written when it is recorded and again when it completes: a tool call's first
    # signal says it is in progress, and it comes before the sandbox command the tool ran.
    echo = [s for s in signals if name_of(s) == "tool" and (s.data or {}).get("function") == "shell_echo"]
    sample = [s for s in signals if s.subject == echo[0].subject]
    started = next(i for i, s in enumerate(sample) if s in echo and (s.data or {}).get("pending"))
    finished = next(i for i, s in enumerate(sample) if s in echo and not (s.data or {}).get("pending"))
    ran = next(i for i, s in enumerate(sample) if i > started and name_of(s) == "sandbox")
    assert started < ran < finished

    # The task's NaN score and infinite metadata are in the files as JSON.
    assert any('"$numberDouble":"NaN"' in json.dumps(line, separators=(",", ":")) for line in strict_lines(live))


def test_a_task_retried_by_eval_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    tasks.FAIL_ONCE_FOR.add((20, 22))

    # q2 fails on the task's first attempt, which fails the task; eval_set() retries the task
    # and runs only q2 again.
    success, logs = eval_set(
        tasks.small_task(),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_small),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
        retry_on_error=0,
        retry_attempts=2,
        retry_wait=0.1,
        max_samples=1,
    )
    assert success and len(logs) == 1

    signals = read_signals(live)
    no_gaps(signals)
    assert [name_of(s) for s in signals].count("task_end") == 2
    assert compare_meaning(Path(logs[0].location), rebuilt_from(live, tmp_path)) == {}


def test_a_run_killed_in_the_middle_of_a_sample_and_started_again(tmp_path: Path) -> None:
    live, log_dir = tmp_path / "signals", tmp_path / "logs"
    command = [sys.executable, "-m", "tests.run_small", str(log_dir)]
    env = {**os.environ, "METR_SIGNALS_TO": str(live)}

    first = subprocess.Popen(command, cwd=REPO, env={**env, "TEST_SLOW_SECONDS": "300"})
    try:
        # Wait until q1 has ended and q2's slow tool call has started: its first signal is
        # written while the tool is still running.
        deadline = time.monotonic() + 90
        while True:
            seen = read_signals(live) if live.exists() else []
            ended = [s for s in seen if name_of(s) == "sample_end"]
            running = [s for s in seen if name_of(s) == "tool" and (s.data or {}).get("function") == "slow_double"]
            if ended and running and (running[-1].data or {}).get("pending"):
                break
            assert first.poll() is None, "the first run ended before it could be killed"
            assert time.monotonic() < deadline, "the first run never reached q2's slow tool call"
            time.sleep(0.2)
    finally:
        first.send_signal(os_signal.SIGKILL)
        first.wait()

    subprocess.run(command, cwd=REPO, env=env, check=True, timeout=120)

    signals = read_signals(live)
    assert len({s.source.split("/")[2] for s in signals}) == 2, "two runs, so two starts of `source`"
    # The killed run leaves its unfinished log behind; the second run writes a new one that
    # holds q1 from the first run and q2 from its own.
    final = max(log_dir.glob("*.eval"))
    finished = read_eval_log(str(final))
    assert finished.status == "success" and len(finished.samples or []) == 2
    assert compare_meaning(final, rebuilt_from(live, tmp_path)) == {}


def test_signals_under_a_hawk_job_have_the_keys_the_bus_will_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    monkeypatch.setenv("METR_SIGNALS_JOB", "job-a")
    logs = inspect_eval(
        tasks.small_task(),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_small),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
    )
    assert logs[0].status == "success"

    lines = strict_lines(live)
    assert lines
    for line in lines:
        # What a runner's credential is held to (the IAM condition checked on a real bus).
        assert line["job"] == "job-a" and line["dataclassification"] == "restricted"
        assert str(line["type"]).startswith("org.metr.inspect.") and str(line["type"]).endswith(".v1")
        assert str(line["source"]).startswith("/runner/job-a/")
        # EventBridge takes `source` as the group id, which it limits to 128 characters.
        assert len(str(line["source"])) <= 128
        assert {"specversion", "id", "sequence", "time"} <= line.keys()
    assert compare_meaning(Path(logs[0].location), rebuilt_from(live, tmp_path)) == {}


def test_the_signal_type_and_the_writers_do_not_import_inspect() -> None:
    code = "import sys, metr_signals; sys.exit('inspect_ai' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code], cwd=REPO, check=False).returncode == 0
