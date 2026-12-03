"""A log to signals and back. The eval is scripted: no provider is called and nothing is mocked."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from inspect_ai.log import read_eval_log, write_eval_log

from metr_signals import Signal, open_exporter, read_signals
from metr_signals.inspect import log_from_signals, signals_from_log
from metr_signals.inspect.compare import compare_meaning, compare_stored
from metr_signals.inspect.produce import name_of


def not_strict_json(constant: str) -> float:
    raise AssertionError(f"{constant} in a signals file: not strict JSON")


def test_a_log_turned_into_signals_and_back_is_the_same_log(kitchen_log: Path, tmp_path: Path) -> None:
    directory = tmp_path / "signals"
    exporter = open_exporter(str(directory))
    assert exporter.export(list(signals_from_log(kitchen_log))) == []
    exporter.shutdown()

    rebuilt = tmp_path / "rebuilt.eval"
    write_eval_log(log_from_signals(read_signals(directory)), str(rebuilt))

    # The same as Inspect reads them, and the same JSON inside as Inspect's own read and rewrite.
    assert compare_meaning(kitchen_log, rebuilt) == {}
    control = tmp_path / "control.eval"
    write_eval_log(read_eval_log(str(kitchen_log), resolve_attachments=True), str(control))
    stored = compare_stored(control, rebuilt)
    assert stored["members_that_differ"] == {} and not stored["only_in_original"] and not stored["only_in_rebuilt"]
    assert stored["identical_members"] > 6

    # The task's NaN score went through the file as strict JSON.
    lines = [line for path in directory.glob("*.jsonl") for line in path.read_text().splitlines()]
    assert any('"$numberDouble":"NaN"' in line for line in lines)
    for line in lines:
        json.loads(line, parse_constant=not_strict_json)


def test_signals_with_one_missing_are_refused(kitchen_log: Path) -> None:
    signals = list(signals_from_log(kitchen_log))

    def without(lost: Signal) -> list[Signal]:
        return [signal for signal in signals if signal is not lost]

    # A hole in a sample's stream or the task's own: the error names the stream.
    for lost in (next(s for s in signals if name_of(s) == "tool"), signals[0]):
        with pytest.raises(ValueError, match=re.escape(f"never arrived for {lost.source}")):
            log_from_signals(without(lost))

    # The last signal of a sample's stream leaves no hole. The task succeeded, so the sample ended.
    lost = next(s for s in signals if name_of(s) == "sample_end")
    with pytest.raises(ValueError, match=re.escape(f"{lost.subject} has no sample_end")):
        log_from_signals(without(lost))
