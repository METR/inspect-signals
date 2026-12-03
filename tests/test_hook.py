"""Scripted evals with the hook on. No provider is called and nothing is mocked.

Each test runs Inspect, reads back the signals the hook wrote to a directory, and compares a log
rebuilt from those signals alone with the log Inspect wrote, events in order.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import inspect_ai._util._async as inspect_async
import pytest
from inspect_ai import eval as inspect_eval
from inspect_ai.log import EvalLog, write_eval_log
from inspect_ai.model import get_model

from metr_signals import read_signals
from metr_signals.inspect import log_from_signals
from metr_signals.inspect.compare import compare_meaning
from metr_signals.inspect.produce import name_of
from tests import tasks


@pytest.fixture(autouse=True)
def the_hook_never_makes_inspect_read_a_log_inside_its_event_loop() -> Iterator[None]:
    """A log Inspect hands a hook reads its whole file, without awaiting, when some of its fields
    are looked at. Inspect does that by re-entering its running event loop, which blocks every
    sample for as long as the read takes, and the first time can crash the run. This flag is the
    one sign Inspect leaves that it happened."""
    yield
    assert not inspect_async._initialised_nest_asyncio


def lines(directory: Path) -> list[dict[str, Any]]:
    """Every line of every signals file, so a signal written twice would show."""
    return [json.loads(line) for path in sorted(directory.glob("*.jsonl")) for line in path.read_text().splitlines()]


def rebuilds(directory: Path, log: EvalLog, tmp_path: Path) -> bool:
    """Whether the directory's signals alone rebuild `log`, with every stream counting 1, 2, 3."""
    numbers: dict[str, list[int]] = {}
    for line in lines(directory):
        numbers.setdefault(line["source"], []).append(int(line["sequence"]))
    assert all(seen == list(range(1, len(seen) + 1)) for seen in numbers.values())
    rebuilt = tmp_path / "rebuilt.eval"
    write_eval_log(log_from_signals(read_signals(directory)), str(rebuilt))
    return compare_meaning(Path(log.location), rebuilt) == {}


def run_small(tmp_path: Path) -> EvalLog:
    [log] = inspect_eval(
        tasks.small_task(),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_small),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
    )
    return log


@pytest.mark.parametrize(
    ("bounded", "message_limit"),
    [
        pytest.param(False, 14, id="plain"),
        # Hawk's runner setting, with one sample longer than the 100 events Inspect then keeps in memory.
        pytest.param(True, 400, id="bounded-long-sample"),
    ],
)
def test_a_live_runs_signals_rebuild_its_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bounded: bool, message_limit: int
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    if bounded:
        monkeypatch.setenv("INSPECT_TRANSCRIPT_BOUNDED", "true")

    [log] = inspect_eval(
        tasks.kitchen_task(message_limit),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
        log_realtime=True,
        log_model_api=True,
        retry_on_error=1,
    )
    assert log.status == "success"

    signals = read_signals(live)
    assert rebuilds(live, log, tmp_path)
    assert len(list(live.glob("*.jsonl"))) == 1, "one exporter, so one file, for the whole run"
    assert {s.source.split("/")[1] for s in signals} == {"inspect"} and not any(s.job for s in signals)

    # An event is written when it is recorded and again when it completes: a tool call's first
    # signal says it is in progress, and it comes before the sandbox command the tool ran.
    echo = [s for s in signals if name_of(s) == "tool" and (s.data or {}).get("function") == "shell_echo"]
    sample = [s for s in signals if s.subject == echo[0].subject]
    started = next(i for i, s in enumerate(sample) if s in echo and (s.data or {}).get("pending"))
    finished = next(i for i, s in enumerate(sample) if s in echo and not (s.data or {}).get("pending"))
    ran = next(i for i, s in enumerate(sample) if i > started and name_of(s) == "sandbox")
    assert started < ran < finished


def test_signals_under_a_hawk_job_have_the_attributes_the_signal_stream_will_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    live = tmp_path / "signals"
    monkeypatch.setenv("METR_SIGNALS_TO", str(live))
    monkeypatch.setenv("METR_SIGNALS_JOB", "job-a")
    log = run_small(tmp_path)

    assert log.status == "success" and rebuilds(live, log, tmp_path)
    for line in lines(live):
        # What a runner's credential is held to.
        assert line["job"] == "job-a" and line["compartment"] == "default"
        assert line["type"].startswith("org.metr.inspect.") and line["type"].endswith(".v1")
        assert line["source"].startswith("/runner/job-a/")
        # EventBridge takes `source` as the group id, which it limits to 128 characters.
        assert len(line["source"]) <= 128
        assert {"specversion", "id", "sequence", "time"} <= line.keys()


@pytest.mark.parametrize("address", ["a-file/signals", "s3://a-bucket/signals"])
def test_a_destination_that_cannot_be_written_leaves_the_run_as_it_was(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, address: str
) -> None:
    (tmp_path / "a-file").write_text("a file where a directory was asked for")
    monkeypatch.setenv("METR_SIGNALS_TO", address if "://" in address else str(tmp_path / address))

    with caplog.at_level(logging.ERROR, logger="metr_signals.inspect.hook"):
        log = run_small(tmp_path)

    assert log.status == "success"
    assert [sample.scores["includes"].value for sample in log.samples or [] if sample.scores] == ["C", "C"]
    said = [record.getMessage() for record in caplog.records if record.name == "metr_signals.inspect.hook"]
    assert said[0].startswith("signals are not being written") and len(said) <= 2
    # A directory that cannot be written says at the end how many signals the run lost.
    assert ("never written" in said[-1]) == ("://" not in address)
