"""Exporters write signals to a destination. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import dataclasses
import datetime
import json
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
        # The newline comes before each signal, so a line that a failed write cut short ends before the next signal.
        lines = "".join("\n" + signal.to_json() for signal in signals).encode()
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            # Opened for each export: a file kept open keeps the bytes of a failed write and writes them later.
            with self.path.open("ab") as file:
                file.write(lines)
        except OSError as error:
            return [Failure(signal, retriable=True, reason=str(error)) for signal in signals]
        return []

    def shutdown(self) -> None: ...


def _local_directory(address: str | Path) -> Path:
    if "://" in str(address):
        raise NotImplementedError(f"{str(address)!r} is not a local directory, the only kind of address so far")
    return Path(address)


def open_exporter(address: str) -> Exporter:
    """Return the exporter for `address`, a directory path.

    Raise `NotImplementedError` for a URL. The exporter for the Signal Stream is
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
                except json.JSONDecodeError:
                    skipped_count += 1
        if skipped_count:
            logger.warning("%s: skipped %d line(s) that are not JSON", path, skipped_count)
    return signals
