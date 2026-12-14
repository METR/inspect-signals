import datetime
from pathlib import Path

import pytest

from metr_signals import DirectoryExporter, Producer, Signal, open_exporter, read_signals

NOW = datetime.datetime(2026, 12, 3, 18, 4, 11, tzinfo=datetime.UTC)


def make_signals(producer: Producer, count: int) -> list[Signal]:
    return [producer.signal("org.metr.test.run.v1", "sample/a", NOW, {"text": "naïve ✓"}) for _ in range(count)]


def test_signals_read_back_in_order_and_a_truncated_line_is_skipped(tmp_path: Path) -> None:
    producer = Producer("/test/run")
    first, second = make_signals(producer, 3), make_signals(producer, 2)
    # A run that is killed and started again has two exporters. The second writes a later file.
    assert open_exporter(str(tmp_path)).export(first) == []
    exporter = DirectoryExporter(tmp_path)
    assert exporter.export(second) == []
    assert read_signals(tmp_path) == first + second

    # Recover a torn write, invalid UTF-8, and valid JSON that is not a Signal before another export.
    exporter.path.write_bytes(exporter.path.read_bytes()[:-5] + b"\n\xff\n{}")
    assert exporter.export(first) == []
    assert read_signals(tmp_path) == first + second[:1] + first


def test_export_returns_a_failure_for_each_signal_not_written(tmp_path: Path) -> None:
    signals = make_signals(Producer("/test/run"), 2)
    # A directory that cannot be created gives a retriable failure.
    (tmp_path / "file").write_text("")
    bad = signals[0].model_copy(update={"data": {"unsupported": object()}})
    batch = [signals[0], bad, signals[1]]
    unwritten = DirectoryExporter(tmp_path / "file" / "signals").export(batch)
    assert [failure.signal for failure in unwritten] == batch
    assert [failure.retriable for failure in unwritten] == [True, False, True]
    [failure] = DirectoryExporter(tmp_path).export(batch)
    assert failure.signal == bad and not failure.retriable and read_signals(tmp_path) == signals
    with pytest.raises(NotImplementedError):
        open_exporter("s3://bucket/prefix")
