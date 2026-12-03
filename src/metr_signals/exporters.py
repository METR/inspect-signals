"""Exporters write signals to a destination. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import dataclasses
import datetime
import io
import json
import urllib.parse
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

from metr_signals.signal import Signal


@dataclasses.dataclass(frozen=True)
class Failure:
    """A signal that was not written. `retriable` is True when sending it again could succeed."""

    signal: Signal
    retriable: bool
    reason: str


class Exporter(Protocol):
    """OpenTelemetry's exporter interface, for signals."""

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        """Write signals in order and block until the destination answers. Return a `Failure` for each signal not written."""
        ...

    def shutdown(self) -> None: ...


class DirectoryExporter:
    """Append signals to a JSON Lines file in a local directory, one line per signal.

    Each exporter writes its own file, named by its start time, so file names sort in start order.
    """

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        self._file: io.FileIO | None = None
        self._last_write_failed = False

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        failures: list[Failure] = []
        lines: list[str] = []
        sent: list[Signal] = []
        for signal in signals:
            try:
                lines.append(signal.to_json() + "\n")
                sent.append(signal)
            except (TypeError, ValueError) as error:
                failures.append(Failure(signal, False, f"not JSON: {error}"))
        try:
            file = self._file or self._open()
            # A failed write can leave a partial line. Start a new line so these signals are not appended to it.
            unwritten = memoryview((("\n" if self._last_write_failed else "") + "".join(lines)).encode())
            while unwritten:
                unwritten = unwritten[file.write(unwritten) :]
            self._last_write_failed = False
        except OSError as error:
            self._last_write_failed = self._file is not None
            failures += [Failure(signal, True, str(error)) for signal in sent]
        return failures

    def _open(self) -> io.FileIO:
        self.directory.mkdir(parents=True, exist_ok=True)
        started = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        # Unbuffered, so the operating system has every byte when `export` returns.
        self._file = (self.directory / f"{started}-{uuid.uuid4().hex[:8]}.jsonl").open("ab", buffering=0)
        return self._file

    def shutdown(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


def _local_directory(address: str | Path) -> Path:
    url = urllib.parse.urlsplit(str(address))
    if url.scheme == "file" and url.netloc in ("", "localhost"):
        return Path(urllib.parse.unquote(url.path))
    if url.scheme or not str(address):
        raise NotImplementedError(f"{str(address)!r} is not a local directory, the only kind of address so far")
    return Path(address)


def open_exporter(address: str) -> Exporter:
    """Return the exporter for an address: a local directory, given as a path or a `file://` URL.

    Raise `NotImplementedError` for any other scheme (`s3://…`, `arn:…`) and for an empty address.
    The exporter for the Signal Stream is https://linear.app/metrevals/issue/PLT-1487.
    """
    return DirectoryExporter(_local_directory(address))


def read_signals(address: str | Path) -> list[Signal]:
    """Return the signals in a local directory, ordered by file name, then by line.

    Skip a line that is not JSON: a killed exporter or a failed write leaves a truncated line.
    Raise `FileNotFoundError` if the directory does not exist.
    """
    directory = _local_directory(address)
    if not directory.is_dir():
        raise FileNotFoundError(f"{directory} is not a directory")
    signals: list[Signal] = []
    for path in sorted(directory.glob("*.jsonl")):
        with path.open("rb") as file:
            for line in file:
                if line.strip():
                    try:
                        signals.append(Signal.from_json(line))
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
    return signals
