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
        self._file: io.TextIOWrapper | None = None

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        failures: list[Failure] = []
        lines: list[str] = []
        encoded: list[Signal] = []
        for signal in signals:
            try:
                lines.append(signal.to_json() + "\n")
                encoded.append(signal)
            except ValueError as error:
                failures.append(Failure(signal, False, f"not JSON: {error}"))
        try:
            file = self._file or self._open()
            file.write("".join(lines))
            file.flush()
        except OSError as error:
            failures += [Failure(signal, True, str(error)) for signal in encoded]
        return failures

    def _open(self) -> io.TextIOWrapper:
        self.directory.mkdir(parents=True, exist_ok=True)
        started = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        self._file = (self.directory / f"{started}-{uuid.uuid4().hex[:8]}.jsonl").open("a", encoding="utf-8")
        return self._file

    def shutdown(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


def _local_directory(address: str | Path) -> Path:
    scheme = urllib.parse.urlsplit(str(address)).scheme
    if scheme == "file":
        return Path.from_uri(str(address))
    if scheme or not str(address):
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
    Raise `FileNotFoundError` if the directory does not exist.
    """
    directory = _local_directory(address)
    if not directory.is_dir():
        raise FileNotFoundError(f"{directory} is not a directory")
    signals: list[Signal] = []
    for path in sorted(directory.glob("*.jsonl")):
        skipped_count = 0
        with path.open("rb") as file:
            for line in file:
                try:
                    signals.append(Signal.from_json(line))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    skipped_count += 1
        if skipped_count:
            logger.warning("%s: skipped %d line(s) that are not JSON", path, skipped_count)
    return signals
