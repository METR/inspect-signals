"""Real (scripted) evals with the hook on. No provider is called and nothing is mocked.

Each test runs Inspect, reads back the signals the hook wrote to a directory, and compares a
log rebuilt from those signals alone with the log Inspect wrote, events in order.
"""

from __future__ import annotations

import json
import os
import re
import signal as os_signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path

import inspect_ai._util._async as inspect_async
import pytest
from inspect_ai import eval as inspect_eval
from inspect_ai import eval_set
from inspect_ai.log import read_eval_log, write_eval_log
from inspect_ai.model import get_model
from inspect_ai.util import CheckpointConfig, TurnInterval

import metr_signals.inspect._registry  # noqa: F401  registers the hook when the package isn't installed
from metr_signals import BatchProcessor, Exporter, Failure, Signal, decode_data, exporters, read_signals
from metr_signals.inspect import check_log, hook, log_from_signals, logs_from_signals, signals_from_log
from metr_signals.inspect.compare import compare_meaning, compare_stored
from metr_signals.inspect.produce import IMAGE_REMOVED, name_of, required_fields
from tests import tasks

REPO = Path(__file__).parent.parent


@pytest.fixture(autouse=True)
def the_hook_never_makes_inspect_read_a_log_inside_its_event_loop() -> Iterator[None]:
    """A log Inspect hands a hook reads its whole file, without awaiting, when some of its fields
    are looked at. Inspect does that by re-entering its running event loop, which blocks every
    sample for as long as the read takes, and the first time can crash the run. This flag is the
    one sign Inspect leaves that it happened."""
    yield
    assert not inspect_async._initialised_nest_asyncio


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


def no_gaps(directory: Path) -> None:
    """Every stream counts 1, 2, 3 with nothing missing and nothing twice.

    From the files' own lines, so a signal written twice would show.
    """
    numbers: dict[str, list[int]] = {}
    for line in strict_lines(directory):
        numbers.setdefault(str(line["source"]), []).append(int(str(line["sequence"])))
    for source, seen in numbers.items():
        assert seen == list(range(1, len(seen) + 1)), source


@pytest.mark.parametrize(
    ("bounded", "message_limit", "max_signal_bytes"),
    [
        pytest.param(False, 14, None, id="plain"),
        # Hawk's runner setting, with one sample longer than the 100 events Inspect then keeps in memory.
        pytest.param(True, 400, None, id="bounded-long-sample"),
        # A destination limit small enough that most signals' `data` has to go to storage.
        pytest.param(False, 14, 1500, id="data-in-storage"),
    ],
)
def test_a_log_survives_signals_from_the_file_and_from_the_live_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bounded: bool, message_limit: int, max_signal_bytes: int | None
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    if bounded:
        monkeypatch.setenv("INSPECT_TRANSCRIPT_BOUNDED", "true")
    if max_signal_bytes:
        monkeypatch.setattr(exporters, "DIRECTORY_MAX_SIGNAL_BYTES", max_signal_bytes)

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
    no_gaps(live)
    assert {s.source.split("/")[1] for s in signals} == {"inspect"}
    assert len(list(live.glob("*.jsonl"))) == 1, "one writer, so one file, for the whole run"
    assert {s.compartment for s in signals} == {"default"} and not any(s.job for s in signals)
    assert compare_meaning(original, rebuilt_from(live, tmp_path)) == {}

    # An event is written when it is recorded and again when it completes: a tool call's first
    # signal says it is in progress, and it comes before the sandbox command the tool ran.
    echo = [s for s in signals if name_of(s) == "tool" and (s.data or {}).get("function") == "shell_echo"]
    sample = [s for s in signals if s.subject == echo[0].subject]
    started = next(i for i, s in enumerate(sample) if s in echo and (s.data or {}).get("pending"))
    finished = next(i for i, s in enumerate(sample) if s in echo and not (s.data or {}).get("pending"))
    ran = next(i for i, s in enumerate(sample) if i > started and name_of(s) == "sandbox")
    assert started < ran < finished

    # With one of those signals missing there is no log to rebuild, and the error names the stream.
    # The same for the task's own stream: without its start, the log would hold no samples.
    for lost in (echo[0], next(s for s in signals if name_of(s) == "task_start")):
        with pytest.raises(ValueError, match=re.escape(f"never arrived for {lost.source}")):
            log_from_signals([s for s in signals if s is not lost])

    # The task's NaN score and infinite metadata are in the files as JSON, in a signal's line or in
    # `data` that was moved to storage.
    payloads = [json.loads(path.read_bytes(), parse_constant=not_json) for path in live.glob("data/*.json")]
    assert any(
        '"$numberDouble":"NaN"' in json.dumps(each, separators=(",", ":")) for each in strict_lines(live) + payloads
    )
    # That key around anything but a string is not a number, and comes back as it is.
    assert decode_data({"$numberDouble": []}) == {"$numberDouble": []}

    lines = [line for path in live.glob("*.jsonl") for line in path.read_bytes().splitlines()]
    if max_signal_bytes:
        # No signal is over the limit. The ones that were are in the file with only the fields
        # their type requires, and everything above read them back whole.
        assert max(len(line) for line in lines) <= max_signal_bytes
        in_storage = [line for line in strict_lines(live) if "dataref" in line]
        assert len(in_storage) > 50
        for signal in read_signals(live, payloads=False):
            if signal.dataref:
                assert signal.data and set(signal.data) <= set(required_fields(signal.type))
        assert len(payloads) == len({line["datasha256"] for line in in_storage})
    else:
        assert not payloads and max(len(line) for line in lines) <= exporters.DIRECTORY_MAX_SIGNAL_BYTES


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
    no_gaps(live)
    assert [name_of(s) for s in signals].count("task_end") == 2
    assert compare_meaning(Path(logs[0].location), rebuilt_from(live, tmp_path)) == {}


def tool_calls(signals: list[Signal], function: str) -> list[Signal]:
    return [s for s in signals if name_of(s) == "tool" and (s.data or {}).get("function") == function]


def kill_then_run_again(
    tmp_path: Path, arguments: list[str], hold: dict[str, str], ready: Callable[[list[Signal]], bool]
) -> tuple[list[Signal], Path]:
    """Run, SIGKILL once the signals written so far satisfy `ready`, run again in the same folders.

    Returns both runs' signals and the log the second run wrote. `hold` is the environment that
    makes the first run stop and wait where the test wants to kill it.
    """
    live, log_dir = tmp_path / "signals", tmp_path / "logs"
    command = [sys.executable, "-m", "tests.run_small", str(log_dir), *arguments]
    env = {**os.environ, "METR_SIGNALS_TO": str(live)}

    first = subprocess.Popen(command, cwd=REPO, env={**env, **hold})
    try:
        deadline = time.monotonic() + 90
        while not ready(read_signals(live) if live.exists() else []):
            assert first.poll() is None, "the first run ended before it could be killed"
            assert time.monotonic() < deadline, "the first run never got to where the test kills it"
            time.sleep(0.2)
    finally:
        first.send_signal(os_signal.SIGKILL)
        first.wait()

    subprocess.run(command, cwd=REPO, env=env, check=True, timeout=120)
    signals = read_signals(live)
    assert len({s.source.split("/")[2] for s in signals}) == 2, "two runs, so two starts of `source`"
    # The killed run leaves its unfinished log behind; the second run writes a new one.
    final = max(log_dir.glob("*.eval"))
    finished = read_eval_log(str(final))
    assert finished.status == "success" and len(finished.samples or []) == 2
    return signals, final


def test_a_run_killed_in_the_middle_of_a_sample_and_started_again(tmp_path: Path) -> None:
    def q2_is_in_its_slow_tool_call(seen: list[Signal]) -> bool:
        # Its first signal is written while the tool is still running.
        running = tool_calls(seen, "slow_double")
        ended = any(name_of(s) == "sample_end" for s in seen)
        return ended and bool(running) and bool((running[-1].data or {}).get("pending"))

    signals, final = kill_then_run_again(tmp_path, [], {"TEST_SLOW_SECONDS": "300"}, q2_is_in_its_slow_tool_call)
    # The second run's log holds q1 from the first run and q2 from its own.
    assert compare_meaning(final, rebuilt_from(tmp_path / "signals", tmp_path)) == {}
    assert [name_of(s) for s in signals].count("sample_end") == 2

    # The log the killed run left behind has no completion time. Its signals still all have a time.
    unfinished = min((tmp_path / "logs").glob("*.eval"))
    assert read_eval_log(str(unfinished), header_only=True).status == "started"
    assert all(s.time for s in signals_from_log(unfinished))


def test_a_sample_resumed_from_a_checkpoint(tmp_path: Path) -> None:
    def q2_is_in_its_third_turn(seen: list[Signal]) -> bool:
        q2_calls = [s for s in tool_calls(seen, "counted_add") if (s.data or {}).get("arguments", {}).get("x") == 20]
        return len({s.originid for s in q2_calls}) == 3 and bool((q2_calls[-1].data or {}).get("pending"))

    # The agent takes a checkpoint after every turn. Killed in q2's third turn, the second run
    # resumes q2 from the checkpoint after its second.
    signals, final = kill_then_run_again(tmp_path, ["checkpoints"], {"TEST_HANG_AT_TURN": "3"}, q2_is_in_its_third_turn)
    assert compare_meaning(final, rebuilt_from(tmp_path / "signals", tmp_path)) == {}

    # Inspect gives the resumed sample a new uuid, so it is a new stream. The events restored
    # from the checkpoint are in it under the ids Inspect gave them in the killed run.
    ended = {s.subject for s in signals if name_of(s) == "sample_end"}
    event_ids = {
        subject: {s.originid for s in signals if s.subject == subject and s.originid}
        for subject in dict.fromkeys(s.subject for s in signals if (s.subject or "").startswith("sample/"))
    }
    (killed,) = [subject for subject in event_ids if subject not in ended]
    resumed = list(event_ids)[-1]
    assert event_ids[killed] & event_ids[resumed]


def test_a_run_on_trio(tmp_path: Path) -> None:
    """Inspect's other async backend."""
    live, log_dir = tmp_path / "signals", tmp_path / "logs"
    env = {**os.environ, "METR_SIGNALS_TO": str(live), "INSPECT_ASYNC_BACKEND": "trio"}
    subprocess.run([sys.executable, "-m", "tests.run_small", str(log_dir)], cwd=REPO, env=env, check=True, timeout=120)

    signals = read_signals(live)
    no_gaps(live)
    assert [name_of(s) for s in signals].count("sample_end") == 2
    final = max(log_dir.glob("*.eval"))
    assert compare_meaning(final, rebuilt_from(live, tmp_path)) == {}
    # A solver wrote down which backend it ran on.
    assert {(sample.metadata or {})["async_backend"] for sample in read_eval_log(str(final)).samples or []} == {"trio"}


def test_a_run_whose_signals_cannot_be_written_is_held_and_goes_on_when_they_can(tmp_path: Path) -> None:
    in_the_way = tmp_path / "in-the-way"
    in_the_way.write_text("")  # a file where the signals directory's parent should be
    live, log_dir, notes = in_the_way / "signals", tmp_path / "logs", tmp_path / "notes"
    # No tolerance, so the hold comes at the first model call: this run is over in less than the
    # five seconds a signal may ordinarily go unwritten.
    env = {**os.environ, "METR_SIGNALS_TO": str(live), "TEST_NOTES": str(notes), "TEST_TOLERANCE_SECONDS": "0"}

    run = subprocess.Popen([sys.executable, "-m", "tests.run_small", str(log_dir)], cwd=REPO, env=env)
    try:
        deadline = time.monotonic() + 90
        while not (notes / "solver-ran").exists():
            assert run.poll() is None, "the run ended before it reached a model call"
            assert time.monotonic() < deadline, "the run never reached a model call"
            time.sleep(0.1)
        # The first sample is at its first model call, with signals it could not write. It stays there.
        time.sleep(3)
        assert run.poll() is None and not (notes / "model-called").exists()

        in_the_way.unlink()  # now the directory can be made
        assert run.wait(timeout=90) == 0
    finally:
        if run.poll() is None:
            run.kill()
            run.wait()

    # It went on by itself, and nothing emitted while it was stopped is missing.
    assert (notes / "model-called").exists()
    no_gaps(live)
    assert [name_of(s) for s in read_signals(live)].count("sample_end") == 2
    assert compare_meaning(max(log_dir.glob("*.eval")), rebuilt_from(live, tmp_path)) == {}


@pytest.mark.parametrize(
    "held_by",
    [
        pytest.param({"METR_SIGNALS_TO": "a-file-in-the-way/signals"}, id="a-directory-that-cannot-be-written"),
        # Nothing can be published, so nothing may go on either.
        pytest.param({"METR_SIGNALS_TO": "s3://no-exporter-for-this-yet/signals"}, id="an-address-with-no-exporter"),
        # Every export raises, which is tried again for ever, as a destination that is down is.
        pytest.param({"METR_SIGNALS_TO": "anywhere", "TEST_EXPORTER_RAISES": "1"}, id="an-exporter-that-raises"),
    ],
)
def test_a_held_run_can_be_stopped(tmp_path: Path, held_by: dict[str, str]) -> None:
    (tmp_path / "a-file-in-the-way").write_text("")
    notes = tmp_path / "notes"
    env = {
        **os.environ,
        **held_by,
        "PYTHONPATH": str(REPO),
        "TEST_NOTES": str(notes),
        "TEST_SHUTDOWN_SECONDS": "2",
        "TEST_HOLD_LOG_SECONDS": "0.5",
        "TEST_TOLERANCE_SECONDS": "0",
    }

    def cpu_seconds(pid: int) -> float:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")  # user and system time

    # Run in `tmp_path`, so the relative directory above is one a file is in the way of.
    run = subprocess.Popen(
        [sys.executable, "-m", "tests.run_small", str(tmp_path / "logs")],
        cwd=tmp_path,
        env=env,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 90
        while not (notes / "solver-ran").exists():
            assert run.poll() is None and time.monotonic() < deadline, "the run never reached a model call"
            time.sleep(0.1)
        # Held at its first model call. The hold waits; it does not spin.
        time.sleep(0.5)
        busy = cpu_seconds(run.pid)
        time.sleep(3)
        assert run.poll() is None and not (notes / "model-called").exists()
        assert cpu_seconds(run.pid) - busy < 1

        # Ctrl-C ends it. The hold is a wait that can be cancelled, and the end of the run gives
        # the unwritten signals the shutdown time (two seconds here) and no more.
        run.send_signal(os_signal.SIGINT)
        said, _ = run.communicate(timeout=30)
    finally:
        if run.poll() is None:
            run.kill()
            run.wait()
    assert not (notes / "model-called").exists()
    # The run's end did that waiting: when the run returned, its processor had closed. (There is
    # no processor for an address with no exporter.)
    left = "[]" if "no-exporter" in held_by["METR_SIGNALS_TO"] else "['Closed']"
    assert f"processors when the run returned: {left}" in said


@pytest.mark.parametrize("limit", ["working_limit", "time_limit"])
def test_signals_that_cannot_be_written_from_the_middle_of_a_sample(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, limit: str
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))

    class DownForAWhile:
        """The directory's exporter, with every export failing between `down_at` and `up_at`."""

        def __init__(self, inner: Exporter) -> None:
            self.inner = inner
            self.down_at = self.up_at = 0.0

        def go_down(self) -> None:
            self.down_at = time.monotonic()
            self.up_at = self.down_at + OUTAGE

        def export(self, signals: Sequence[Signal]) -> list[Failure]:
            if self.down_at <= time.monotonic() < self.up_at:
                return [Failure(signal, True, "down") for signal in signals]
            failures = self.inner.export(signals)
            not_written = {failure.signal.id for failure in failures}
            written_at.update({s.id: time.monotonic() for s in signals if s.id not in not_written})
            return failures

        def shutdown(self) -> None:
            self.inner.shutdown()

    class NotingWhenEmitted(BatchProcessor):
        def emit(self, signal: Signal) -> None:
            emitted_at[signal.id] = time.monotonic()
            super().emit(signal)

    OUTAGE, LIMIT, TOLERANCE, TOOL = 4.0, 3, 1.0, 1.5
    destinations: list[DownForAWhile] = []
    emitted_at: dict[str, float] = {}
    written_at: dict[str, float] = {}

    def processor(address: str) -> BatchProcessor:
        destinations.append(DownForAWhile(exporters.open_exporter(address)))
        return NotingWhenEmitted(destinations[-1], tolerance=TOLERANCE, retry_after=0.1)

    monkeypatch.setattr(hook, "open_processor", processor)
    monkeypatch.setattr(hook.SignalHooks, "hold_log_seconds", 1.0)
    tasks.MODEL_CALLS.clear()
    # The destination goes down in the middle of a sample, inside a tool call. The sample's next
    # tool call takes longer than a signal may go unwritten, so by the sample's next model call
    # the processor is behind.
    tasks.WHEN_ADD_IS_CALLED.append(lambda: destinations[0].go_down())
    monkeypatch.setenv("TEST_SLOW_EVERY_SAMPLE", "1")
    monkeypatch.setenv("TEST_SLOW_SECONDS", str(TOOL))

    # Each sample has a limit of three seconds, of working time or of clock time. The outage is four.
    logs = inspect_eval(
        tasks.small_task(),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_small),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
        working_limit=LIMIT if limit == "working_limit" else None,
        time_limit=LIMIT if limit == "time_limit" else None,
    )
    assert logs[0].status == "success"
    (destination,) = destinations
    # When a model was called, no signal had been unwritten for longer than is tolerated. (The
    # tenth of a second is for the time between the hook's look and the call itself.)
    for called in tasks.MODEL_CALLS:
        old = called - TOLERANCE - 0.1
        unwritten = [id for id, at in emitted_at.items() if at < old and written_at[id] > called]
        assert not unwritten, f"{len(unwritten)} signal(s) had been unwritten too long when a model was called"
    # Signals did go unwritten for most of the outage.
    assert max(written_at[id] - emitted_at[id] for id in emitted_at) > LIMIT - 1

    samples = read_eval_log(logs[0].location).samples or []
    after_the_outage = [at for at in tasks.MODEL_CALLS if at >= destination.up_at]
    if limit == "working_limit":
        # Time spent held is waiting, not working: both samples went on after the outage and finished.
        assert after_the_outage
        assert [(sample.limit, sample.error) for sample in samples] == [(None, None), (None, None)]
        assert all((s.total_time or 0) > OUTAGE - 1 and (s.working_time or 0) < LIMIT for s in samples)
    else:
        # Clock time runs on while a sample is held: both ended with their time limit, still
        # held, without another model call.
        assert not after_the_outage
        assert [sample.limit.type if sample.limit else None for sample in samples] == ["time", "time"]

    # Nothing is missing, and each sample's own record says it was held.
    no_gaps(live)
    rebuilt = rebuilt_from(live, tmp_path)
    assert compare_meaning(Path(logs[0].location), rebuilt) == {}
    for sample in read_eval_log(str(rebuilt)).samples or []:
        said = [event.message.message for event in sample.events if event.event == "logger"]
        assert any("held before a model call" in text for text in said), sample.id


def test_two_tasks_in_one_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    logs = inspect_eval(
        [tasks.small_task("one"), tasks.small_task("two")],
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_small),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
        max_tasks=2,
    )
    signals = read_signals(live)
    no_gaps(live)
    rebuilt = {log.eval.task: log for log in logs_from_signals(signals)}
    assert rebuilt.keys() == {"one", "two"}
    for log in logs:
        mine = tmp_path / f"{log.eval.task}.eval"
        write_eval_log(rebuilt[log.eval.task], str(mine))
        assert compare_meaning(Path(log.location), mine) == {}

    # The same through the command line.
    def metr_signals(*arguments: str) -> int:
        command = [sys.executable, "-m", "metr_signals.inspect.cli", *arguments]
        return subprocess.run(command, cwd=REPO, check=False, capture_output=True, timeout=120).returncode

    assert metr_signals("compare", logs[0].location, str(live)) == 0
    assert metr_signals("check", logs[0].location, logs[1].location) == 0
    assert metr_signals("to-log", str(live), str(tmp_path / "rebuilt")) == 0
    assert len(list((tmp_path / "rebuilt").glob("*.eval"))) == 2
    # A directory with none of the log's task in it is a difference, not a pass.
    assert metr_signals("compare", logs[0].location, str(tmp_path / "logs")) == 1


def test_a_sample_retried_from_a_checkpoint_in_the_same_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    tasks.FAIL_Q2_ONCE_AT_TURN.append(3)

    # q2 fails in its third turn. Inspect retries it under the same sample uuid, from the
    # checkpoint after its second turn, so the retry starts with events the first attempt recorded.
    success, logs = eval_set(
        tasks.agent_task(),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_agent),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
        retry_attempts=0,
        retry_on_error=1,
        max_samples=1,
        log_model_api=True,
        checkpoint=CheckpointConfig(trigger=TurnInterval(every=1), retention="retain"),
    )
    assert success
    retries = [(s.data or {})["will_retry"] for s in read_signals(live) if name_of(s) == "sample_attempt_end"]
    assert retries.count(True) == 1
    # Each attempt is published whole, so the last one alone holds the sample's events.
    assert compare_meaning(Path(logs[0].location), rebuilt_from(live, tmp_path)) == {}


@pytest.mark.parametrize("log_images", [True, False])
def test_samples_that_go_the_ways_a_real_run_can(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, log_images: bool
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    logs = inspect_eval(
        tasks.odd_task(),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_odd),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
        fail_on_error=False,
        log_images=log_images,
    )
    signals = read_signals(live)
    no_gaps(live)
    ends = {(s.data or {})["sample"]["id"]: s for s in signals if name_of(s) == "sample_end"}
    assert ends.keys() == {"plain", "setup-fails", "image", "torn-text"}
    assert compare_meaning(Path(logs[0].location), rebuilt_from(live, tmp_path)) == {}

    # The sandbox's setup script failed, so Inspect called no attempt hook for the sample. Its
    # events are published all the same.
    failed = [name_of(s) for s in signals if s.subject == ends["setup-fails"].subject]
    assert "sample_attempt_start" not in failed and {"sample_init", "error"} <= set(failed)

    # With `log_images` off Inspect keeps images out of its log, and they are kept out of signals.
    written = "".join(path.read_text() for path in live.glob("*.jsonl"))
    assert (tasks.IMAGE in written) == log_images
    assert (IMAGE_REMOVED in written) != log_images

    # The tool result that is half a surrogate pair is in the file, which is still UTF-8.
    assert "half an emoji: \\ud83d" in written


def test_signals_under_a_hawk_job_have_the_attributes_the_signal_stream_will_check(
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
        # What a runner's credential is held to (the IAM condition, tried on a real EventBridge bus).
        assert line["job"] == "job-a" and line["compartment"] == "default"
        assert str(line["type"]).startswith("org.metr.inspect.") and str(line["type"]).endswith(".v1")
        assert str(line["source"]).startswith("/runner/job-a/")
        # EventBridge takes `source` as the group id, which it limits to 128 characters.
        assert len(str(line["source"])) <= 128
        assert {"specversion", "id", "sequence", "time"} <= line.keys()
    assert compare_meaning(Path(logs[0].location), rebuilt_from(live, tmp_path)) == {}


def test_the_signal_type_exporters_and_processors_do_not_import_inspect() -> None:
    code = "import sys, metr_signals; sys.exit('inspect_ai' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code], cwd=REPO, check=False).returncode == 0
