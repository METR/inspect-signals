import logging
import os
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import inspect_ai._util._async as inspect_async
import pytest
from inspect_ai import Task, eval_set
from inspect_ai import eval as inspect_eval
from inspect_ai.dataset import Sample
from inspect_ai.log import EvalLog, write_eval_log
from inspect_ai.model import get_model
from inspect_ai.solver import generate

from metr_signals import read_signals
from metr_signals.inspect import log_from_signals
from metr_signals.inspect.compare import compare_meaning
from metr_signals.inspect.produce import name_of
from tests import tasks


@pytest.fixture(autouse=True)
def fail_if_log_read_on_event_loop() -> Iterator[None]:
    """Fail a test in which the hook made Inspect read a log on the running event loop.

    Reading some fields of the log that Inspect hands a hook loads the whole file by re-entering
    the event loop, which can crash the run. Inspect sets this flag when that happens.
    """
    inspect_async._initialised_nest_asyncio = False
    yield
    assert not inspect_async._initialised_nest_asyncio


@pytest.fixture(autouse=True)
def clear_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("INSPECT_TRANSCRIPT_BOUNDED", "METR_SIGNALS_JOB"):
        monkeypatch.delenv(name, raising=False)


def rebuilds(directory: Path, log: EvalLog, tmp_path: Path) -> bool:
    """Return True if the signals in `directory` rebuild `log`."""
    write_eval_log(log_from_signals(read_signals(directory)), str(tmp_path / "rebuilt.eval"))
    return compare_meaning(Path(log.location), tmp_path / "rebuilt.eval") == {}


@pytest.mark.parametrize(
    ("bounded", "message_limit", "job"),
    [
        pytest.param(False, 14, None, id="plain"),
        # As in a Hawk runner: a job, bounded transcripts, and a sample longer than the 100 events Inspect keeps in memory.
        pytest.param(True, 400, "job-a", id="bounded-long-sample-under-a-job"),
    ],
)
def test_a_live_runs_signals_rebuild_its_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bounded: bool, message_limit: int, job: str | None
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    if bounded:
        monkeypatch.setenv("INSPECT_TRANSCRIPT_BOUNDED", "true")
    if job:
        monkeypatch.setenv("METR_SIGNALS_JOB", job)

    log = tasks.run_kitchen(tmp_path / "logs", message_limit)

    signals = read_signals(live)
    assert log.status == "success" and rebuilds(live, log, tmp_path)
    assert len(list(live.glob("*.jsonl"))) == 1, "one exporter writes one file for the whole run"
    # The attributes the Signal Stream checks for a runner. EventBridge limits `source` to 128 characters.
    source_prefix = f"/runner/{job}/" if job else "/inspect/"
    assert all(s.job == job and s.compartment == "default" and s.source.startswith(source_prefix) for s in signals)
    assert all(
        len(s.source) <= 128 and s.type.startswith("org.metr.inspect.") and s.type.endswith(".v1") for s in signals
    )
    # A tool call's first signal is in progress and is written before the sandbox command the tool runs.
    tool = next(s for s in signals if name_of(s) == "tool")
    stream = [s for s in signals if s.source == tool.source]
    report_positions = [position for position, s in enumerate(stream) if s.originid == tool.originid]
    sandbox_position = next(
        position for position, s in enumerate(stream) if position > report_positions[0] and name_of(s) == "sandbox"
    )
    assert (tool.data or {}).get("pending") and report_positions[0] < sandbox_position < report_positions[-1]
    signals_per_event = Counter(s.originid for s in signals if s.originid)
    assert max(signals_per_event.values()) <= 3, "a model call has three reports; no event has more signals"


@pytest.mark.parametrize("address", ["a-file/signals", "s3://a-bucket/signals"])
def test_a_destination_that_cannot_be_written_leaves_the_run_as_it_was(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, address: str
) -> None:
    (tmp_path / "a-file").write_text("a file where the directory should be")
    monkeypatch.setenv("METR_SIGNALS_TO", address if "://" in address else str(tmp_path / address))

    with caplog.at_level(logging.ERROR, logger="metr_signals.inspect.hook"):
        log = tasks.run_kitchen(tmp_path / "logs")

    assert log.status == "success" and len(log.samples or []) == 6
    messages = [record.getMessage() for record in caplog.records if record.name == "metr_signals.inspect.hook"]
    assert messages[0].startswith("signals are not being written") and len(messages) <= 2


def test_a_task_retried_by_eval_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    live, log_dir = tmp_path / "signals", str(tmp_path / "logs")
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    task, model = tasks.kitchen_task(14), get_model("mockllm/model", custom_outputs=tasks.scripted)

    # Sample k2 fails on the first attempt at the task, which fails the task. `eval_set()` retries the
    # task under a new eval id and runs the unfinished samples again.
    success, logs = eval_set(
        task, model=model, log_dir=log_dir, display="none", retry_on_error=0, retry_wait=0.1, max_samples=1
    )

    assert success and len(logs) == 1 and rebuilds(live, logs[0], tmp_path)
    assert [name_of(s) for s in read_signals(live)].count("task_end") == 2


def test_a_run_killed_in_the_middle_of_a_sample_and_started_again(tmp_path: Path) -> None:
    live, repository = tmp_path / "signals", Path(__file__).parent.parent
    command = [sys.executable, "-m", "tests.run_eval_set", str(tmp_path / "logs")]
    env = {**os.environ, "METR_SIGNALS_TO": str(live)}

    def one_sample_ended_and_next_tool_call_in_progress() -> bool:
        signals = read_signals(live) if live.exists() else []
        tool_data = [s.data or {} for s in signals if name_of(s) == "tool"]
        a_sample_ended = any(name_of(s) == "sample_end" for s in signals)
        return a_sample_ended and bool(tool_data) and bool(tool_data[-1].get("pending"))

    first_run = subprocess.Popen(command, cwd=repository, env={**env, "TEST_SLOW_SECONDS": "300"})
    try:
        deadline = time.monotonic() + 90
        while not one_sample_ended_and_next_tool_call_in_progress():
            assert first_run.poll() is None and time.monotonic() < deadline, "the first run never reached the slow tool"
            time.sleep(0.2)
    finally:
        first_run.kill()
        first_run.wait()

    # The second run finishes the task. It exits 0 only if the signals of both runs rebuild the task's log.
    subprocess.run(command, cwd=repository, env=env, check=True, timeout=120)
    run_ids = {s.source.split("/")[2] for s in read_signals(live)}
    assert len(run_ids) == 2, "each run writes under its own `source`"


def test_a_sample_whose_sandbox_setup_fails_is_written_when_it_ends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    task = Task(dataset=[Sample(input="add 2 and 3", setup="exit 1")], solver=generate(), sandbox="local")

    [log] = inspect_eval(
        task, model="mockllm/model", log_dir=str(tmp_path / "logs"), display="none", fail_on_error=False
    )

    # Inspect calls no attempt hook for this sample. The signals still have its events.
    names = {name_of(s) for s in read_signals(live)}
    assert "sample_attempt_start" not in names and {"sample_init", "error", "sample_end"} <= names
    assert rebuilds(live, log, tmp_path)
