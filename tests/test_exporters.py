import datetime
import math
from pathlib import Path

import pytest

from metr_signals import DirectoryExporter, Producer, Signal, open_exporter, read_signals

NOW = datetime.datetime(2026, 12, 3, 18, 4, 11, tzinfo=datetime.UTC)


def numbered(producer: Producer, count: int) -> list[Signal]:
    return [producer.signal("org.metr.test.v1", "sample/a", NOW, {"text": "naïve ✓"}) for _ in range(count)]


def test_signals_read_back_in_order_and_a_line_cut_short_is_passed_over(tmp_path: Path) -> None:
    producer = Producer("/test/run")
    first, second = numbered(producer, 3), numbered(producer, 2)
    # Two exporters, as when a run is killed and started again: the second writes a later file.
    for batch in (first, second):
        exporter = open_exporter(f"file://{tmp_path}")
        assert exporter.export(batch) == []
        exporter.shutdown()
    assert read_signals(tmp_path) == first + second

    # A killed exporter leaves a last line without its newline, or cut in the middle of a character.
    last_file = max(tmp_path.glob("*.jsonl"))
    whole = last_file.read_bytes()
    last_file.write_bytes(whole[:-1])
    assert read_signals(tmp_path) == first + second
    last_file.write_bytes(whole[:-5])
    assert read_signals(tmp_path) == first + second[:1]


def test_export_returns_a_failure_for_each_signal_the_destination_does_not_have(tmp_path: Path) -> None:
    good, other = numbered(Producer("/test/run"), 2)
    not_json = other.model_copy(update={"data": {"score": math.nan}})
    refused = DirectoryExporter(tmp_path / "signals").export([not_json, good])
    assert [(failure.signal, failure.retriable) for failure in refused] == [(not_json, False)]
    assert read_signals(tmp_path / "signals") == [good]

    # A directory that cannot be made: nothing raises, and the signal could be sent again.
    (tmp_path / "file").write_text("")
    unwritten = DirectoryExporter(tmp_path / "file" / "signals").export([good])
    assert [(failure.signal, failure.retriable) for failure in unwritten] == [(good, True)]
    with pytest.raises(NotImplementedError):
        open_exporter("s3://bucket/prefix")
