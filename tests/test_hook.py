import logging
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import inspect_ai._util._async as inspect_async
import pytest
from inspect_ai.log import EvalLog, write_eval_log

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
