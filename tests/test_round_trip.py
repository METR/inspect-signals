from pathlib import Path

import pytest
from inspect_ai.log import read_eval_log, write_eval_log

from metr_signals import open_exporter, read_signals
from metr_signals.inspect import log_from_signals, signals_from_log
from metr_signals.inspect.compare import compare_logs
from metr_signals.inspect.produce import name_of


def test_a_log_turned_into_signals_and_back_is_the_same_log(kitchen_log: Path, tmp_path: Path) -> None:
    signals = list(signals_from_log(kitchen_log))
    exporter = open_exporter(str(tmp_path / "signals"))
    assert exporter.export(signals) == []
    exporter.shutdown()

    rebuilt = tmp_path / "rebuilt.eval"
    write_eval_log(log_from_signals(read_signals(tmp_path / "signals")), str(rebuilt))
    assert compare_logs(kitchen_log, rebuilt) == {}

    # The comparison reports a log that differs.
    changed = read_eval_log(str(rebuilt))
    (changed.samples or [])[0].metadata = {"note": 1}
    write_eval_log(changed, str(rebuilt))
    assert compare_logs(kitchen_log, rebuilt) == {"/samples/k1 epoch 1/metadata/note": 1}

    # A signal missing from the middle of a stream is a hole. The log is not rebuilt.
    lost = next(signal for signal in signals if name_of(signal) == "tool")
    with pytest.raises(ValueError, match="never arrived"):
        log_from_signals([signal for signal in signals if signal is not lost])
