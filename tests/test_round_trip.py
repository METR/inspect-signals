from pathlib import Path

import pytest
from inspect_ai.log import write_eval_log

from metr_signals import open_exporter, read_signals
from metr_signals.inspect import log_from_signals, signals_from_log
from metr_signals.inspect.compare import compare_logs
from metr_signals.inspect.produce import name_of


def test_a_log_turned_into_signals_and_back_is_the_same_log(scripted_log: Path, tmp_path: Path) -> None:
    signals = list(signals_from_log(scripted_log))
    exporter = open_exporter(str(tmp_path / "signals"))
    assert exporter.export(signals) == []
    exporter.shutdown()

    rebuilt = log_from_signals(read_signals(tmp_path / "signals"))
    write_eval_log(rebuilt, str(tmp_path / "rebuilt.eval"))
    # `compare_logs` matches samples by id and epoch, so a sample that came back twice needs the count.
    assert len(rebuilt.samples or []) == 6 and compare_logs(scripted_log, tmp_path / "rebuilt.eval") == {}

    # A signal missing from the middle of a stream is a hole. The log is not rebuilt.
    lost = next(signal for signal in signals if name_of(signal) == "tool")
    with pytest.raises(ValueError, match="never arrived"):
        log_from_signals([signal for signal in signals if signal is not lost])
