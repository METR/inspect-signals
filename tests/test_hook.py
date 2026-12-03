"""Scripted evals with the hook on: a log rebuilt from the signals it wrote is compared with Inspect's log."""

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
def the_hook_does_not_make_inspect_read_a_log_inside_its_event_loop() -> Iterator[None]:
    """The log Inspect hands a hook reads its whole file by re-entering the running event loop when
    some of its fields are looked at, which can crash the run. This flag is the sign it happened."""
    inspect_async._initialised_nest_asyncio = False
    yield
    assert not inspect_async._initialised_nest_asyncio


@pytest.fixture(autouse=True)
def settings_come_from_the_test_not_the_callers_shell(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("INSPECT_TRANSCRIPT_BOUNDED", "METR_SIGNALS_JOB"):
        monkeypatch.delenv(name, raising=False)


def rebuilds(directory: Path, log: EvalLog, tmp_path: Path) -> bool:
    """Whether the directory's signals alone rebuild `log`. A stream with a hole is refused on the way."""
    write_eval_log(log_from_signals(read_signals(directory)), str(tmp_path / "rebuilt.eval"))
    return compare_meaning(Path(log.location), tmp_path / "rebuilt.eval") == {}


@pytest.mark.parametrize(
    ("bounded", "message_limit", "job"),
    [
        pytest.param(False, 14, None, id="plain"),
        # Hawk's runner: bounded transcripts with a sample past the 100 events Inspect then keeps in memory, and a job.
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
    assert len(list(live.glob("*.jsonl"))) == 1, "one exporter, so one file, for the whole run"
    # What the Signal Stream holds a runner to. EventBridge limits `source`, its group id, to 128 characters.
    start = f"/runner/{job}/" if job else "/inspect/"
    assert all(s.job == job and s.compartment == "default" and s.source.startswith(start) for s in signals)
    assert all(
        len(s.source) <= 128 and s.type.startswith("org.metr.inspect.") and s.type.endswith(".v1") for s in signals
    )
    # An event is written when it is recorded and again when it completes: a tool call's first
    # signal says it is in progress, and it comes before the sandbox command the tool ran.
    tool = next(s for s in signals if name_of(s) == "tool")
    stream = [s for s in signals if s.source == tool.source]
    reports = [i for i, s in enumerate(stream) if s.originid == tool.originid]
    ran = next(i for i, s in enumerate(stream) if i > reports[0] and name_of(s) == "sandbox")
    assert (tool.data or {}).get("pending") and reports[0] < ran < reports[-1]
    assert max(Counter(s.originid for s in signals if s.originid).values()) <= 3, "no event is written over again"


@pytest.mark.parametrize("address", ["a-file/signals", "s3://a-bucket/signals"])
def test_a_destination_that_cannot_be_written_leaves_the_run_as_it_was(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, address: str
) -> None:
    (tmp_path / "a-file").write_text("a file where a directory was asked for")
    monkeypatch.setenv("METR_SIGNALS_TO", address if "://" in address else str(tmp_path / address))

    with caplog.at_level(logging.ERROR, logger="metr_signals.inspect.hook"):
        log = tasks.run_kitchen(tmp_path / "logs")

    assert log.status == "success" and len(log.samples or []) == 6
    said = [record.getMessage() for record in caplog.records if record.name == "metr_signals.inspect.hook"]
    assert said[0].startswith("signals are not being written") and len(said) <= 2


def test_a_task_retried_by_eval_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    task, model = tasks.kitchen_task(14), get_model("mockllm/model", custom_outputs=tasks.scripted)

    # k2 fails on the task's first attempt, which fails the task. eval_set() retries the task under
    # a new eval id and runs again only the samples that had not finished.
    arguments = {"retry_on_error": 0, "retry_wait": 0.1, "max_samples": 1}
    success, logs = eval_set(task, model=model, log_dir=str(tmp_path / "logs"), display="none", **arguments)

    assert success and len(logs) == 1 and rebuilds(live, logs[0], tmp_path)
    assert [name_of(s) for s in read_signals(live)].count("task_end") == 2


def test_a_run_killed_in_the_middle_of_a_sample_and_started_again(tmp_path: Path) -> None:
    live, root = tmp_path / "signals", Path(__file__).parent.parent
    command = [sys.executable, "-m", "tests.run_small", str(tmp_path / "logs")]
    env = {**os.environ, "METR_SIGNALS_TO": str(live)}

    def a_sample_has_ended_and_the_next_is_in_its_slow_tool_call() -> bool:
        seen = read_signals(live) if live.exists() else []
        tools = [s.data or {} for s in seen if name_of(s) == "tool"]
        return any(name_of(s) == "sample_end" for s in seen) and bool(tools) and bool(tools[-1].get("pending"))

    first = subprocess.Popen(command, cwd=root, env={**env, "TEST_SLOW_SECONDS": "300"})
    try:
        deadline = time.monotonic() + 90
        while not a_sample_has_ended_and_the_next_is_in_its_slow_tool_call():
            assert first.poll() is None and time.monotonic() < deadline, "the first run never got to its slow tool"
            time.sleep(0.2)
    finally:
        first.kill()
        first.wait()

    # The second run finishes the task, and exits 0 only if both runs' signals rebuild its log.
    subprocess.run(command, cwd=root, env=env, check=True, timeout=120)
    assert len({s.source.split("/")[2] for s in read_signals(live)}) == 2, "two runs, so two starts of `source`"


def test_a_sample_whose_sandbox_setup_fails_is_written_when_it_ends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    task = Task(dataset=[Sample(input="add 2 and 3", setup="exit 1")], solver=generate(), sandbox="local")

    [log] = inspect_eval(
        task, model="mockllm/model", log_dir=str(tmp_path / "logs"), display="none", fail_on_error=False
    )

    # Inspect called no attempt hook for the sample, and its events are in the signals all the same.
    names = {name_of(s) for s in read_signals(live)}
    assert "sample_attempt_start" not in names and {"sample_init", "error", "sample_end"} <= names
    assert rebuilds(live, log, tmp_path)
