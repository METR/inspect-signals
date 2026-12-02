"""Where signals go. The hook only ever calls `write` and `close`."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

from metr_signals.fmt import Signal


class Sink(Protocol):
    def write(self, signal: Signal) -> None:
        """Take one signal. Called on Inspect's event loop, so it must not wait on the network."""
        ...

    def close(self) -> None: ...


class JsonlSink:
    """One signal per line, as CloudEvents JSON, appended to a file."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        # Stays open for the whole run; `close` is called from the hook's on_run_end.
        self._file = path.open("a", buffering=1)

    def write(self, signal: Signal) -> None:
        self._file.write(signal.model_dump_json(exclude_none=True) + "\n")

    def close(self) -> None:
        self._file.close()
