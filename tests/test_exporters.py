"""The exporters, `Offload` and `SimpleProcessor`, against destinations that fail the ways real ones do.

The scripted exporter here stands in for a destination that is down or refuses a signal, the
one place these tests do not use the real thing. The full disk is a real file-size limit.
"""

from __future__ import annotations

import asyncio
import errno
import hashlib
import io
import json
import logging
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

from metr_signals import (
    DirectoryExporter,
    DirectoryPayloads,
    Failure,
    Offload,
    Publisher,
    Signal,
    SimpleProcessor,
    read_signals,
)

REPO = Path(__file__).parent.parent
LIMIT = 2000


def numbered(count: int, start: int = 0, pad: int = 0) -> list[Signal]:
    """Signals whose bodies are `{"n": 0}`, `{"n": 1}`, …, each made `pad` bytes longer if asked."""
    publisher = numbered.publisher  # type: ignore[attr-defined]
    return [
        publisher.signal(
            "org.metr.test.thing.v1",
            "stream",
            "2026-12-02T00:00:00+00:00",
            {"n": n, **({"pad": "x" * pad} if pad else {})},
        )
        for n in range(start, start + count)
    ]


@pytest.fixture(autouse=True)
def one_publisher() -> None:
    numbered.publisher = Publisher("/test/run")  # type: ignore[attr-defined]


def n_of(signals: Sequence[Signal]) -> list[int]:
    return [(signal.data or {})["n"] for signal in signals]


class Destination:
    """Takes every signal, unless `down` (retriable) or the signal's n is in `refuses` (not)."""

    def __init__(self, refuses: Sequence[int] = ()) -> None:
        self.took: list[Signal] = []
        self.calls = 0
        self.down = False
        self.refuses = refuses

    @property
    def has(self) -> list[int]:
        return n_of(self.took)

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        self.calls += 1
        if self.down:
            return [Failure(signal, True, "down") for signal in signals]
        refused = [signal for signal in signals if (signal.data or {}).get("n") in self.refuses]
        self.took += [signal for signal in signals if signal not in refused]
        return [Failure(signal, False, "refused") for signal in refused]

    def shutdown(self) -> None:
        pass


def test_a_body_over_the_limit_goes_to_storage_and_the_reader_puts_it_back(tmp_path: Path) -> None:
    small, big = numbered(1)[0], numbered(1, start=1, pad=3 * LIMIT)[0]
    exporter = Offload(DirectoryExporter(tmp_path), LIMIT, DirectoryPayloads(tmp_path))
    assert exporter.export([small, big]) == []
    exporter.shutdown()

    raw = next(tmp_path.glob("*.jsonl")).read_bytes().splitlines()
    first, second = (json.loads(line) for line in raw)
    assert all(len(line) <= LIMIT for line in raw)
    assert first["data"] == small.data and "dataref" not in first
    # The big one travels without its body, which is a file named by the hash of its bytes.
    assert "data" not in second and second["dataref"] == f"bodies/{second['datasha256']}.json"
    assert hashlib.sha256((tmp_path / second["dataref"]).read_bytes()).hexdigest() == second["datasha256"]

    assert [signal.data for signal in read_signals(tmp_path)] == [small.data, big.data]
    assert [signal.data for signal in read_signals(tmp_path, payloads=False)] == [small.data, None]


def test_offload_reports_failures_as_the_signals_it_was_given(tmp_path: Path) -> None:
    class NoRoomOnce(DirectoryPayloads):
        refused = False

        def store(self, payload: bytes) -> str:
            if not self.refused:
                self.refused = True
                raise OSError("no room")
            return super().store(payload)

    destination = Destination()
    exporter = Offload(destination, LIMIT, NoRoomOnce(tmp_path))
    signals = [*numbered(1), *numbered(1, start=1, pad=3 * LIMIT), *numbered(1, start=2)]

    # The payload cannot be stored: that signal and the one after it are worth sending again,
    # and the destination has only the one before, so it gets them in order.
    failures = exporter.export(signals)
    assert [(failure.signal, failure.retriable) for failure in failures] == [(signals[1], True), (signals[2], True)]
    assert destination.took == [signals[0]]

    # The destination is down: what comes back is the signal as given, body and all.
    destination.down = True
    assert [failure.signal for failure in exporter.export(signals[1:])] == signals[1:]

    destination.down = False
    assert exporter.export(signals[1:]) == []
    assert [signal.id for signal in destination.took] == [signal.id for signal in signals]
    assert [signal.dataref is not None for signal in destination.took] == [False, True, False]


def test_a_signal_too_long_even_without_its_body_is_refused(tmp_path: Path) -> None:
    exporter = Offload(DirectoryExporter(tmp_path), 100, DirectoryPayloads(tmp_path))
    (signal,) = numbered(1)
    (failure,) = exporter.export([signal])
    assert failure.signal == signal and not failure.retriable


def test_a_processor_keeps_what_it_can_still_send_and_drops_what_was_refused(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def main() -> None:
        destination = Destination(refuses=[3])
        processor = SimpleProcessor(destination, retry_after=0.05)
        processor.emit(numbered(1)[0])
        assert destination.has == [0]  # in the destination before `emit` returns

        destination.down = True
        for signal in numbered(4, start=1):
            processor.emit(signal)
        # The first of the four was tried and failed; the three after it, inside `retry_after`, were not.
        assert destination.calls == 2
        assert caplog.text == "", "`emit` does not log"
        assert not await processor.force_flush(0.2)
        assert destination.has == [0] and destination.calls > 2

        destination.down = False
        assert await processor.force_flush()
        # In order, without the one the destination refused, which was dropped.
        assert destination.has == [0, 1, 2, 4]
        assert await processor.shutdown()

    with caplog.at_level(logging.WARNING, logger="metr_signals.processors"):
        asyncio.run(main())
    # One warning when it starts, not one per attempt, and one when it is over.
    assert caplog.text.count("signal(s) not written for 0 seconds: down") == 1
    assert caplog.text.count("signals are being written again") == 1
    assert "1 signal(s) refused and dropped, the last org.metr.test.thing.v1" in caplog.text


def test_a_destination_that_refuses_every_signal_does_not_hold_or_loop(caplog: pytest.LogCaptureFixture) -> None:
    class RefusesAll(Destination):
        def export(self, signals: Sequence[Signal]) -> list[Failure]:
            self.calls += 1
            return [Failure(signal, False, "refused") for signal in signals]

    async def main() -> None:
        processor = SimpleProcessor(RefusesAll())
        for signal in numbered(3):
            processor.emit(signal)
        assert await processor.force_flush(1)
        assert await processor.shutdown(1)

    with caplog.at_level(logging.WARNING, logger="metr_signals.processors"):
        asyncio.run(main())
    assert caplog.text.count("refused and dropped") == 1 and "3 signal(s) refused" in caplog.text


def test_shutdown_with_a_timeout_gives_up_and_says_what_is_lost(caplog: pytest.LogCaptureFixture) -> None:
    async def main() -> None:
        destination = Destination()
        destination.down = True
        processor = SimpleProcessor(destination, retry_after=0.05)
        processor.emit(numbered(1)[0])
        assert not await processor.shutdown(0.2)

    asyncio.run(main())
    assert "1 signal(s) were still unwritten at shutdown and are lost" in caplog.text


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
    signals = numbered(3, pad=20)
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


def test_reading_a_signal_whose_payload_is_missing_or_not_the_one_stored(tmp_path: Path) -> None:
    exporter = Offload(DirectoryExporter(tmp_path), LIMIT, DirectoryPayloads(tmp_path))
    assert exporter.export(numbered(1, pad=3 * LIMIT)) == []
    exporter.shutdown()
    (payload,) = (tmp_path / "bodies").glob("*.json")

    payload.write_bytes(payload.read_bytes().replace(b"x", b"y", 1))
    with pytest.raises(ValueError, match="is not the one signal"):
        read_signals(tmp_path)
    payload.unlink()
    with pytest.raises(FileNotFoundError):
        read_signals(tmp_path)
    assert [signal.data for signal in read_signals(tmp_path, payloads=False)] == [None]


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


def test_reading_a_file_with_a_line_cut_inside_a_character(tmp_path: Path) -> None:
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
    assert after.export(numbered(1, start=1)) == []
    after.shutdown()
    (next_file,) = (tmp_path / "next").glob("*.jsonl")
    path.write_bytes(whole + cut + b"\n" + next_file.read_bytes())
    assert n_of(read_signals(tmp_path)) == [0, 1]
