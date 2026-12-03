"""The directory exporter, `Offload` and the reader, with writes and stores that fail the ways real ones do."""

from __future__ import annotations

import errno
import hashlib
import io
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from metr_signals import DirectoryExporter, DirectoryPayloads, Offload, open_exporter, read_signals
from tests.destinations import Destination, Numbered, n_of

REPO = Path(__file__).parent.parent
LIMIT = 2000


def test_only_a_path_or_a_file_url_is_a_local_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    # An address meant for the Signal Stream or a bucket is never taken for a directory named like it.
    for address in ["s3://bucket/signals", "S3://bucket/signals", "gs://bucket/signals", "arn:aws:events:bus", ""]:
        with pytest.raises(NotImplementedError):
            open_exporter(address)
    assert list(tmp_path.iterdir()) == []

    for address in ["signals", f"file://{tmp_path}/more", "./with:colon"]:
        assert open_exporter(address).export(Numbered()(1)) == []
    assert sorted(path.name for path in tmp_path.iterdir()) == ["more", "signals", "with:colon"]


def test_data_over_the_limit_goes_to_storage_and_the_reader_puts_it_back(tmp_path: Path) -> None:
    numbered = Numbered()
    (small,), (big,) = numbered(1), numbered(1, pad=3 * LIMIT)
    exporter = Offload(DirectoryExporter(tmp_path), LIMIT, DirectoryPayloads(tmp_path))
    assert exporter.export([small, big]) == []
    exporter.shutdown()

    raw = next(tmp_path.glob("*.jsonl")).read_bytes().splitlines()
    first, second = (json.loads(line) for line in raw)
    assert all(len(line) <= LIMIT for line in raw)
    assert first["data"] == small.data and "dataref" not in first
    # The big one travels without its `data`, which is a file named by the hash of its bytes.
    assert "data" not in second and second["dataref"] == f"data/{second['datasha256']}.json"
    assert hashlib.sha256((tmp_path / second["dataref"]).read_bytes()).hexdigest() == second["datasha256"]

    assert [signal.data for signal in read_signals(tmp_path)] == [small.data, big.data]
    assert [signal.data for signal in read_signals(tmp_path, payloads=False)] == [small.data, None]
    # Read back whole, a signal is as it was before its `data` was moved.
    assert read_signals(tmp_path) == [small, big]


def test_a_signal_over_the_limit_keeps_the_fields_its_type_requires(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    numbered = Numbered()
    (big,), (bigger,) = numbered(1, pad=3 * LIMIT), numbered(1, pad=3 * LIMIT)
    bigger = bigger.model_copy(update={"type": "org.metr.test.bigger.v1"})
    # For the second type, a required field is itself what makes the signal too long.
    required = {big.type: ("n",), bigger.type: ("n", "pad")}
    exporter = Offload(DirectoryExporter(tmp_path), LIMIT, DirectoryPayloads(tmp_path), required.__getitem__)
    assert exporter.export([big, bigger]) == []
    exporter.shutdown()

    first, second = read_signals(tmp_path, payloads=False)
    # What a consumer filters on is still there, with the pointer to the rest.
    assert first.data == {"n": 0} and first.dataref is not None
    # Too long even so: it goes without them, and that is logged as critical.
    assert second.data is None and second.dataref is not None
    assert [record.levelname for record in caplog.records] == ["CRITICAL"]
    assert "with only its required fields" in caplog.text
    # Either way the whole `data` comes back from storage.
    assert read_signals(tmp_path) == [big, bigger]


def test_offload_reports_failures_as_the_signals_it_was_given(tmp_path: Path) -> None:
    class NoRoomOnce(DirectoryPayloads):
        refused = False

        def store(self, payload: bytes) -> str:
            if not self.refused:
                self.refused = True
                raise OSError("no room")
            return super().store(payload)

    numbered = Numbered()
    destination = Destination()
    exporter = Offload(destination, LIMIT, NoRoomOnce(tmp_path))
    signals = [*numbered(1), *numbered(1, pad=3 * LIMIT), *numbered(1)]

    # The payload cannot be stored: that signal and the one after it are worth sending again,
    # and the destination has only the one before, so it gets them in order.
    failures = exporter.export(signals)
    assert [(failure.signal, failure.retriable) for failure in failures] == [(signals[1], True), (signals[2], True)]
    assert destination.took == [signals[0]]
    assert not list(tmp_path.rglob("*.partial")), "a store that failed leaves nothing behind"

    # The destination is down: what comes back is the signal as given, `data` and all.
    destination.down = True
    assert [failure.signal for failure in exporter.export(signals[1:])] == signals[1:]

    destination.down = False
    assert exporter.export(signals[1:]) == []
    assert [signal.id for signal in destination.took] == [signal.id for signal in signals]
    assert [signal.dataref is not None for signal in destination.took] == [False, True, False]


def test_signals_too_long_without_their_data_or_not_json_are_refused(tmp_path: Path) -> None:
    first, long_subject, no_data, a_set, last = Numbered()(5)
    # Over the limit with its `data` moved to storage, over it with no `data` to move, and
    # holding a value JSON has no form for.
    long_subject = long_subject.model_copy(update={"subject": "s" * LIMIT})
    no_data = no_data.model_copy(update={"subject": "s" * LIMIT, "data": None})
    a_set = a_set.model_copy(update={"data": {"n": 3, "seen": {1, 2}}})
    signals = [first, long_subject, no_data, a_set, last]

    exporter = Offload(DirectoryExporter(tmp_path), LIMIT, DirectoryPayloads(tmp_path))
    failures = exporter.export(signals)
    assert [(failure.signal, failure.retriable) for failure in failures] == [(each, False) for each in signals[1:4]]
    exporter.shutdown()
    # The signals around them are written.
    assert n_of(read_signals(tmp_path)) == [0, 4]

    # The directory's exporter refuses what is not JSON with nothing in front of it, too.
    alone = DirectoryExporter(tmp_path / "alone")
    assert [(failure.signal, failure.retriable) for failure in alone.export([first, a_set, last])] == [(a_set, False)]
    alone.shutdown()
    assert n_of(read_signals(tmp_path / "alone")) == [0, 4]


class CutOnce(DirectoryExporter):
    """A directory whose file takes `room` more bytes and then, once, has no space left."""

    def __init__(self, directory: Path, room: int) -> None:
        super().__init__(directory)
        self.room: int | None = room

    def _open(self, path: Path) -> io.FileIO:
        real = super()._open(path)
        exporter = self

        class File(io.FileIO):
            def write(self, data: Any) -> int:
                if exporter.room is None:
                    return real.write(data)
                if exporter.room == 0:
                    exporter.room = None
                    raise OSError(errno.ENOSPC, "No space left on device")
                # As the operating system does it: the write that runs out of room says how
                # many bytes went in, and the one after it fails.
                room, exporter.room = exporter.room, 0
                return real.write(bytes(data)[:room])

        return File(real.fileno(), "ab", closefd=False)


def test_a_write_cut_at_any_byte_loses_nothing_and_writes_nothing_twice(tmp_path: Path) -> None:
    signals = Numbered()(3, pad=20)
    lengths = [len(signal.to_json().encode()) + 1 for signal in signals]
    for room in range(sum(lengths)):
        directory = tmp_path / str(room)
        exporter = CutOnce(directory, room)
        # A signal is reported as a failure exactly when its text is not all in the file.
        there = sum(1 for n in range(3) if sum(lengths[: n + 1]) - 1 <= room)
        assert [failure.signal for failure in exporter.export(signals)] == signals[there:], room
        assert exporter.export(signals[there:]) == []
        exporter.shutdown()
        assert n_of(read_signals(directory)) == [0, 1, 2], room


def test_a_disk_that_fills_in_the_middle_of_a_write(tmp_path: Path) -> None:
    done = subprocess.run(
        [sys.executable, "-m", "tests.run_disk_full", str(tmp_path / "signals")],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert json.loads(done.stdout) == {"order": list(range(11)), "half_lines": 1}


def test_reading_a_signal_whose_payload_is_missing_or_not_the_one_stored(tmp_path: Path) -> None:
    exporter = Offload(DirectoryExporter(tmp_path), LIMIT, DirectoryPayloads(tmp_path))
    assert exporter.export(Numbered()(1, pad=3 * LIMIT)) == []
    exporter.shutdown()
    (payload,) = (tmp_path / "data").glob("*.json")

    payload.write_bytes(payload.read_bytes().replace(b"x", b"y", 1))
    with pytest.raises(ValueError, match="is not the one signal"):
        read_signals(tmp_path)
    payload.unlink()
    with pytest.raises(FileNotFoundError):
        read_signals(tmp_path)
    assert [signal.data for signal in read_signals(tmp_path, payloads=False)] == [None]


def test_reading_a_file_with_a_line_cut_short_or_lacking_only_its_newline(tmp_path: Path) -> None:
    numbered = Numbered()
    exporter = DirectoryExporter(tmp_path)
    assert exporter.export(numbered(1)) == []
    exporter.shutdown()
    (path,) = tmp_path.glob("*.jsonl")
    whole = path.read_bytes()
    cut = '{"specversion":"1.0","data":{"text":"é'.encode()[:-1]

    # Cut and left, as by a process that was killed.
    path.write_bytes(whole + cut)
    assert n_of(read_signals(tmp_path)) == [0]

    # Cut, then ended and followed by the next write, as by an exporter whose disk filled.
    after = DirectoryExporter(tmp_path / "next")
    assert after.export(numbered(1)) == []
    after.shutdown()
    (next_file,) = (tmp_path / "next").glob("*.jsonl")
    path.write_bytes(whole + cut + b"\n" + next_file.read_bytes())
    assert n_of(read_signals(tmp_path)) == [0, 1]

    # Whole but for its newline, as by an exporter that ran out of room right there and was then
    # killed: it had counted the signal as written. One byte shorter, the line is not a signal.
    second = next_file.read_bytes().removesuffix(b"\n")
    path.write_bytes(whole + second)
    assert n_of(read_signals(tmp_path)) == [0, 1]
    path.write_bytes(whole + second[:-1])
    assert n_of(read_signals(tmp_path)) == [0]
