"""Exporters write signals to a destination. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import dataclasses
import datetime
import io
import json
import logging
import urllib.parse
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

from metr_signals.signal import Signal

logger = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class Failure:
    """A signal that was not written. `retriable` is True when writing it again could succeed."""

    signal: Signal
    retriable: bool
    reason: str


class Exporter(Protocol):
    """A destination for signals. Follows OpenTelemetry's `SpanExporter`."""

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        """Write signals in order and block until the destination answers. Return a `Failure` for each signal not written."""
        ...

    def shutdown(self) -> None: ...


class DirectoryExporter:
    """Append signals to a JSON Lines file in a local directory, one line per signal.

    Each exporter writes its own file, named by its start time, so file names sort in start order.
    """

    def __init__(self, directory: str | Path) -> None:
        self.directory: Path = Path(directory)
        self._file: io.FileIO | None = None

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        # The newline comes before each signal, so a line that a failed write cut short ends before the next signal.
        unwritten = memoryview("".join("\n" + signal.to_json() for signal in signals).encode())
        try:
            file = self._file or self._open()
            while unwritten:
                unwritten = unwritten[file.write(unwritten) :]
        except OSError as error:
            return [Failure(signal, True, str(error)) for signal in signals]
        return []

    def _open(self) -> io.FileIO:
        self.directory.mkdir(parents=True, exist_ok=True)
        started = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        # Unbuffered: a buffered file keeps the bytes of a failed write and writes them later.
        self._file = (self.directory / f"{started}-{uuid.uuid4().hex[:8]}.jsonl").open("ab", buffering=0)
        return self._file

    def shutdown(self) -> None:
        if self._file is not None:
            self._file.close()


def _local_directory(address: str | Path) -> Path:
    scheme = urllib.parse.urlsplit(str(address)).scheme
    if scheme == "file":
        return Path.from_uri(str(address))
    if scheme:
        raise NotImplementedError(f"{str(address)!r} is not a local directory, the only kind of address so far")
    return Path(address)


def open_exporter(address: str) -> Exporter:
    """Return the exporter for `address`, a local directory given as a path or a `file://` URL.

    Raise `NotImplementedError` for any other address. The exporter for the Signal Stream is
    https://linear.app/metrevals/issue/PLT-1487.
    """
    return DirectoryExporter(_local_directory(address))


def read_signals(address: str | Path) -> list[Signal]:
    """Return the signals in a local directory, ordered by file name, then by line.

    Skip a line that is not JSON, with a warning: a killed exporter leaves its last line truncated.
    """
    signals: list[Signal] = []
    for path in sorted(_local_directory(address).glob("*.jsonl")):
        skipped_count = 0
        with path.open("rb") as file:
            for line in filter(bytes.strip, file):
                try:
                    signals.append(Signal.from_json(line))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    skipped_count += 1
        if skipped_count:
            logger.warning("%s: skipped %d line(s) that are not JSON", path, skipped_count)
    return signals
