"""A log to signals and back. The eval is scripted: no provider is called and nothing is mocked."""

from pathlib import Path

import pytest
from inspect_ai.log import write_eval_log

from metr_signals import open_exporter, read_signals
from metr_signals.inspect import log_from_signals, signals_from_log
from metr_signals.inspect.compare import compare_meaning
from metr_signals.inspect.produce import name_of


def test_a_log_turned_into_signals_and_back_is_the_same_log(kitchen_log: Path, tmp_path: Path) -> None:
    signals = list(signals_from_log(kitchen_log))
    exporter = open_exporter(str(tmp_path / "signals"))
    assert exporter.export(signals) == []
    exporter.shutdown()

    rebuilt = tmp_path / "rebuilt.eval"
    write_eval_log(log_from_signals(read_signals(tmp_path / "signals")), str(rebuilt))
    assert compare_meaning(kitchen_log, rebuilt) == {}

    # A signal lost from the middle of a stream leaves a hole, and no log is rebuilt from it.
    lost = next(signal for signal in signals if name_of(signal) == "tool")
    with pytest.raises(ValueError, match="never arrived"):
        log_from_signals([signal for signal in signals if signal is not lost])
