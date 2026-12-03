"""Where signals go, and reading them back. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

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
    """A signal the destination does not have: `retriable` if sending it again could work, refused if not."""

    signal: Signal
    retriable: bool
    reason: str


class Exporter(Protocol):
    """A destination. The interface is OpenTelemetry's exporter."""

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        """Send signals in order and block for the answer. Returns a failure for each the destination lacks."""
        ...

    def shutdown(self) -> None: ...


class DirectoryExporter:
    """Appends signals to one JSON Lines file in a local directory, a line per signal.

    The file is named by the time the exporter started, so a directory's files sort in the order they were started.
    """

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        self._file: io.FileIO | None = None
        self._cut = False  # a write failed, so the file may end in the middle of a line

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
            # After a failed write, end whatever line it left, so these signals start their own.
            unwritten = memoryview((("\n" if self._cut else "") + "".join(lines)).encode())
            while unwritten:
                unwritten = unwritten[file.write(unwritten) :]
            self._cut = False
        except OSError as error:
            self._cut = self._file is not None
            failures += [Failure(signal, True, str(error)) for signal in sent]
        return failures

    def _open(self) -> io.FileIO:
        self.directory.mkdir(parents=True, exist_ok=True)
        started = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        # Unbuffered: when `export` returns, the operating system has what was written.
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
    """The exporter for an address: a local directory, as a path or a `file://` URL.

    Any other scheme (`s3://…`, `arn:…`) or an empty address raises `NotImplementedError` until the Signal Stream exists.
    """
    return DirectoryExporter(_local_directory(address))


def read_signals(address: str | Path) -> list[Signal]:
    """A local directory's signals: files in the order their exporters started, a file's lines in order.

    A line that is not JSON is passed over: a killed exporter or a failed write leaves a line cut short,
    and part of a JSON object is never JSON. A whole last line that lacks only its newline is read.
    Raises `FileNotFoundError` if there is no such directory.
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
