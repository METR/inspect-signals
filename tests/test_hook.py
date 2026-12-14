import logging
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import override

import inspect_ai._util.registry as inspect_registry
import pytest
from inspect_ai import Task, eval_set
from inspect_ai import eval as inspect_eval
from inspect_ai.dataset import Sample
from inspect_ai.event import Event, ModelEvent
from inspect_ai.hooks import hooks
from inspect_ai.log import EvalLog, read_eval_log, read_eval_log_sample_summaries, write_eval_log
from inspect_ai.model import get_model
from inspect_ai.solver import generate

from metr_signals import DirectoryExporter, read_signals
from metr_signals.inspect import log_from_signals
from metr_signals.inspect.compare import compare_logs
from metr_signals.inspect.hook import SignalHooks
from metr_signals.inspect.produce import name_of
from tests import tasks


def signals_rebuild_log(directory: Path, log: EvalLog, tmp_path: Path) -> bool:
    rebuilt = log_from_signals(read_signals(directory))
    write_eval_log(rebuilt, str(tmp_path / "rebuilt.eval"))
    # `compare_logs` matches samples by id and epoch, so a sample that came back twice needs the count.
    same_count = len(rebuilt.samples or []) == len(read_eval_log_sample_summaries(log.location))
    return same_count and compare_logs(Path(log.location), tmp_path / "rebuilt.eval") == {}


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

    log = tasks.run_scripted_task(tmp_path / "logs", message_limit)

    signals = read_signals(live)
    assert log.status == "success" and signals_rebuild_log(live, log, tmp_path)
    assert len(list(live.glob("*.jsonl"))) == 1, "one exporter writes one file for the whole run"
    # The attributes the Signal Stream checks for a runner. EventBridge limits `source` to 128 characters.
    source_prefix = f"/runner/{job}/" if job else "/inspect/"
    assert all(s.job == job and s.source.startswith(source_prefix) and len(s.source) <= 128 for s in signals)
    # A tool call's first signal is in progress and is written before the sandbox command the tool runs.
    tool = next(s for s in signals if name_of(s) == "tool")
    stream = [s for s in signals if s.source == tool.source]
    report_positions = [position for position, s in enumerate(stream) if s.originid == tool.originid]
    sandbox_position = next(
        position for position, s in enumerate(stream) if position > report_positions[0] and name_of(s) == "sandbox"
    )
    assert (tool.data or {}).get("pending") and report_positions[0] < sandbox_position < report_positions[-1]


def test_an_injected_exporter_and_event_transform_rebuild_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    live, job = tmp_path / "signals", "injected-job"
    monkeypatch.delenv("METR_SIGNALS_TO", raising=False)
    monkeypatch.setenv("METR_SIGNALS_JOB", "overridden-job")
    eval_thread = threading.get_ident()
    shutdown_threads: list[int] = []

    class RecordingDirectoryExporter(DirectoryExporter):
        @override
        def shutdown(self) -> None:
            shutdown_threads.append(threading.get_ident())

    def transform(event: Event, live: bool) -> Event:
        if isinstance(event, ModelEvent) and not event.pending:
            return event.model_copy(update={"metadata": {**(event.metadata or {}), "injected_image": tasks.PIXEL}})
        return event

    name = "injected_signals_test"

    @hooks(name=name, description="Injected exporter integration")
    class InjectedHooks(SignalHooks):
        def __init__(self) -> None:
            super().__init__(lambda: RecordingDirectoryExporter(live), job=job, transform_event=transform)

    try:
        log = tasks.run_scripted_task(tmp_path / "logs")
    finally:
        registry = vars(inspect_registry)["_registry"]
        for key in list(registry):
            if key.endswith(f"/{name}"):
                del registry[key]

    signals = read_signals(live)
    assert log.status == "success" and signals
    assert all(signal.job == job and signal.source.startswith(f"/runner/{job}/") for signal in signals)
    assert shutdown_threads and eval_thread not in shutdown_threads
    rebuilt = log_from_signals(signals)
    models = [event for sample in rebuilt.samples or [] for event in sample.events if isinstance(event, ModelEvent)]
    assert models
    for event in models:
        assert event.metadata is not None
        assert event.metadata.pop("injected_image") == "<base64-data-removed>"
        if not event.metadata:
            event.metadata = None
    # The transform annotates a copy; removing that annotation restores the original log exactly.
    write_eval_log(rebuilt, str(tmp_path / "rebuilt.eval"))
    assert len(rebuilt.samples or []) == 6 and compare_logs(Path(log.location), tmp_path / "rebuilt.eval") == {}


# A directory that cannot be created is logged at the first failed write and at the end of the run.
@pytest.mark.parametrize(("address", "log_line_count"), [("a-file/signals", 2), ("s3://a-bucket/signals", 1)])
def test_a_destination_that_cannot_be_written_leaves_the_run_as_it_was(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, address: str, log_line_count: int
) -> None:
    (tmp_path / "a-file").write_text("a file where the directory should be")
    monkeypatch.setenv("METR_SIGNALS_TO", address if "://" in address else str(tmp_path / address))

    with caplog.at_level(logging.ERROR, logger="metr_signals.inspect.hook"):
        log = tasks.run_scripted_task(tmp_path / "logs")

    assert log.status == "success" and len(log.samples or []) == 6
    messages = [record.getMessage() for record in caplog.records if record.name == "metr_signals.inspect.hook"]
    assert messages[0].startswith("signals are not being written") and len(messages) == log_line_count


def test_a_task_retried_by_eval_set(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    live, log_dir = tmp_path / "signals", str(tmp_path / "logs")
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    task, model = tasks.scripted_task(14), get_model("mockllm/model", custom_outputs=tasks.scripted)

    # Sample k2 fails, which fails the task. `eval_set()` runs the task again under a new eval id,
    # with the samples that did not finish.
    success, logs = eval_set(
        task, model=model, log_dir=log_dir, display="none", retry_on_error=0, retry_wait=0.1, max_samples=1
    )

    assert success and len(logs) == 1 and signals_rebuild_log(live, logs[0], tmp_path)
    assert [name_of(s) for s in read_signals(live)].count("task_end") == 2


def test_a_run_killed_in_the_middle_of_a_sample_and_started_again(tmp_path: Path) -> None:
    live, log_dir, repository = tmp_path / "signals", tmp_path / "logs", Path(__file__).parent.parent
    command = [sys.executable, "-m", "tests.run_eval_set", str(log_dir)]
    env = {**os.environ, "METR_SIGNALS_TO": str(live), "METR_SIGNALS_JOB": ""}

    def second_sample_in_tool_call() -> bool:
        signals = read_signals(live)
        tool_data = [s.data or {} for s in signals if name_of(s) == "tool"]
        a_sample_ended = any(name_of(s) == "sample_end" for s in signals)
        return a_sample_ended and bool(tool_data) and bool(tool_data[-1].get("pending"))

    first_run = subprocess.Popen(command, cwd=repository, env={**env, "TEST_SLOW_SECONDS": "300"})
    try:
        deadline = time.monotonic() + 90
        while not second_sample_in_tool_call():
            assert first_run.poll() is None and time.monotonic() < deadline, "the first run never reached the slow tool"
            time.sleep(0.2)
    finally:
        first_run.kill()
        first_run.wait()
    subprocess.run(command, cwd=repository, env=env, check=True, timeout=120)

    log = read_eval_log(str(max(log_dir.glob("*.eval"))), header_only=True)
    assert signals_rebuild_log(live, log, tmp_path)
    assert len({s.source.split("/")[2] for s in read_signals(live)}) == 2, "each run writes under its own `source`"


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
    assert signals_rebuild_log(live, log, tmp_path)
