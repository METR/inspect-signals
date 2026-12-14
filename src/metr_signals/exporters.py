"""Exporters write signals to a destination. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import dataclasses
import datetime
import logging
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
        started = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        self.path: Path = Path(directory) / f"{started}-{uuid.uuid4().hex[:8]}.jsonl"

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        failures: dict[int, Failure] = {}
        lines: list[str] = []
        for index, signal in enumerate(signals):
            try:
                # A leading newline ends any partial record left by a failed write.
                lines.append("\n" + signal.to_json())
            except (TypeError, ValueError) as error:
                failures[index] = Failure(signal, retriable=False, reason=str(error))
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="ascii") as file:
                file.writelines(lines)
        except OSError as error:
            return [
                failures.get(index) or Failure(signal, retriable=True, reason=str(error))
                for index, signal in enumerate(signals)
            ]
        return list(failures.values())

    def shutdown(self) -> None: ...


def _local_directory(address: str | Path) -> Path:
    if "://" in str(address):
        raise NotImplementedError(f"{str(address)!r} is not a local directory, the only kind of address so far")
    return Path(address)


def open_exporter(address: str) -> Exporter:
    """Open a directory exporter. URLs raise `NotImplementedError`."""
    return DirectoryExporter(_local_directory(address))


def read_signals(address: str | Path) -> list[Signal]:
    """Return the signals in a local directory, ordered by file name, then by line.

    Skip invalid records with a warning: a killed exporter can leave a damaged last line.
    """
    signals: list[Signal] = []
    for path in sorted(_local_directory(address).glob("*.jsonl")):
        skipped_count = 0
        with path.open("rb") as file:
            for line in filter(bytes.strip, file):
                try:
                    signals.append(Signal.from_json(line))
                except ValueError:
                    skipped_count += 1
        if skipped_count:
            logger.warning("%s: skipped %d invalid signal(s)", path, skipped_count)
    return signals
