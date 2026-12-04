import datetime
import math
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
    for batch in (first, second):
        exporter = open_exporter(tmp_path.as_uri())
        assert exporter.export(batch) == []
        exporter.shutdown()
    assert read_signals(tmp_path) == first + second

    # A killed exporter leaves a last line without its newline, or truncated.
    last_file = max(tmp_path.glob("*.jsonl"))
    whole = last_file.read_bytes()
    last_file.write_bytes(whole[:-1])
    assert read_signals(tmp_path) == first + second
    last_file.write_bytes(whole[:-5])
    assert read_signals(tmp_path) == first + second[:1]


def test_export_returns_a_failure_for_each_signal_not_written(tmp_path: Path) -> None:
    good, other = make_signals(Producer("/test/run"), 2)
    not_json = other.model_copy(update={"data": {"score": math.nan}})
    refused = DirectoryExporter(tmp_path / "signals").export([not_json, good])
    assert [(failure.signal, failure.retriable) for failure in refused] == [(not_json, False)]
    assert read_signals(tmp_path / "signals") == [good]

    # A directory that cannot be created gives a retriable failure.
    (tmp_path / "file").write_text("")
    unwritten = DirectoryExporter(tmp_path / "file" / "signals").export([good])
    assert [(failure.signal, failure.retriable) for failure in unwritten] == [(good, True)]
    with pytest.raises(NotImplementedError):
        open_exporter("s3://bucket/prefix")
