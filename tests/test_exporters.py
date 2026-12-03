import datetime
import math
import resource
import signal
from pathlib import Path

import pytest

from metr_signals import DirectoryExporter, Producer, Signal, open_exporter, read_signals

NOW = datetime.datetime(2026, 12, 3, 18, 4, 11, tzinfo=datetime.UTC)


def numbered(producer: Producer, count: int) -> list[Signal]:
    return [producer.signal("org.metr.test.v1", "sample/a", NOW, {"text": "naïve ✓"}) for _ in range(count)]


def test_signals_read_back_in_the_order_written(tmp_path: Path) -> None:
    producer = Producer("/test/run")
    batches = [numbered(producer, 3), numbered(producer, 2)]

    # Two exporters, as when a run is killed and started again: the second writes a later file.
    for batch in batches:
        exporter = open_exporter(f"file://{tmp_path}")
        assert exporter.export(batch[:1]) == [] and exporter.export(batch[1:]) == []
        exporter.shutdown()

    assert len(list(tmp_path.glob("*.jsonl"))) == 2
    assert read_signals(tmp_path) == batches[0] + batches[1]


def test_a_line_cut_short_is_passed_over_and_one_lacking_only_its_newline_is_read(tmp_path: Path) -> None:
    first, last = numbered(Producer("/test/run"), 2)
    file = tmp_path / "signals.jsonl"
    first_line = f"{first.to_json()}\n".encode()
    whole = first_line + last.to_json().encode()

    file.write_bytes(whole)
    assert read_signals(tmp_path) == [first, last]
    # Cut anywhere, the middle of a character included, the last line is not a signal.
    for size in range(len(first_line), len(whole)):
        file.write_bytes(whole[:size])
        assert read_signals(tmp_path) == [first], size


def test_export_returns_a_failure_for_each_signal_the_directory_does_not_have(tmp_path: Path) -> None:
    good, other = numbered(Producer("/test/run"), 2)
    not_json = other.model_copy(update={"data": {"score": math.nan}})

    exporter = DirectoryExporter(tmp_path / "signals")
    refused = exporter.export([not_json, good])
    exporter.shutdown()
    assert [(failure.signal, failure.retriable) for failure in refused] == [(not_json, False)]
    assert read_signals(tmp_path / "signals") == [good]

    # A directory that cannot be made: nothing raises, and each signal could be sent again.
    (tmp_path / "file").write_text("")
    unwritten = DirectoryExporter(tmp_path / "file" / "signals").export([good, other])
    assert [(failure.signal, failure.retriable) for failure in unwritten] == [(good, True), (other, True)]


def test_a_write_that_fails_part_way_does_not_cost_the_signals_written_after_it(tmp_path: Path) -> None:
    producer = Producer("/test/run")
    before, during, after = numbered(producer, 2), numbered(producer, 3), numbered(producer, 2)
    exporter = DirectoryExporter(tmp_path)
    assert exporter.export(before) == []
    (file,) = tmp_path.glob("*.jsonl")

    # A disk that fills in the middle of a write: the file may grow by a line and a half.
    limit = file.stat().st_size + len(during[0].to_json().encode()) * 3 // 2
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    handler = signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE, (limit, hard))
    try:
        failures = exporter.export(during)
    finally:
        resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
        signal.signal(signal.SIGXFSZ, handler)
    assert [(failure.signal, failure.retriable) for failure in failures] == [(sent, True) for sent in during]

    assert exporter.export(after) == []
    exporter.shutdown()
    assert read_signals(tmp_path) == [*before, during[0], *after]


def test_only_a_path_or_a_file_url_is_a_local_directory(tmp_path: Path) -> None:
    for address in (str(tmp_path), f"file://{tmp_path}", "relative/directory"):
        assert isinstance(open_exporter(address), DirectoryExporter)
    not_directories = ("s3://bucket/prefix", "arn:aws:events:us-west-2:123456789012:event-bus/signals", "", "file://")
    for address in not_directories:
        with pytest.raises(NotImplementedError):
            open_exporter(address)
