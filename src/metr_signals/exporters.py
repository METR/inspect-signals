"""Where signals go and reading them back, for a local directory. Nothing here imports Inspect."""

from __future__ import annotations

import dataclasses
import datetime
import io
import json
import re
import uuid
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Protocol

from metr_signals.signal import Signal

# How an address that is not a path begins: a URL's scheme, of two letters or more.
_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]+:")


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


class DirectoryReader:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    def signals(self) -> Iterator[Signal]:
        """The directory's signals in the order they were written: files by name, lines in order.

        A line that is not JSON is passed over: a killed exporter or a failed write leaves a line cut short,
        and part of a JSON object is never JSON. A whole last line that lacks only its newline is read.
        """
        for path in sorted(self.directory.glob("*.jsonl")):
            with path.open("rb") as file:
                for line in file:
                    if not line.strip():
                        continue
                    try:
                        yield Signal.from_json(line)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue


def _local_directory(address: str | Path) -> Path:
    path = str(address).removeprefix("file://")
    if not path or _SCHEME.match(path):
        raise NotImplementedError(f"{str(address)!r} is not a local directory, the only kind of address so far")
    return Path(path)


def open_exporter(address: str) -> Exporter:
    """The exporter for an address: a local directory, as a path or a `file://` URL.

    Any other scheme (`s3://…`, `arn:…`) or an empty address raises `NotImplementedError` until the Signal Stream exists.
    """
    return DirectoryExporter(_local_directory(address))


def read_signals(address: str | Path) -> list[Signal]:
    """A local directory's signals, in the order they were written."""
    return list(DirectoryReader(_local_directory(address)).signals())
