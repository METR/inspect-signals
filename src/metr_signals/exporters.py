"""Destinations for signals, and reading them back. Nothing here imports Inspect.

    Exporter       export(signals) blocks until the destination has answered, and returns a
                   Failure for each signal the destination does not have
    PayloadStore   store() and get() for `data` too big for a destination
    Offload        an exporter in front of another: moves the `data` of a signal over a size
                   limit to a PayloadStore

The names and the split from processors (processors.py) are OpenTelemetry's. This module ships
them for a local directory: `DirectoryExporter`, `DirectoryPayloads` and `DirectoryReader`.
Exporters for S3 and EventBridge come with the Signal Stream.
"""

from __future__ import annotations

import contextlib
import dataclasses
import datetime
import hashlib
import io
import json
import logging
import re
import uuid
from collections.abc import AsyncIterator, Callable, Collection, Iterator, Sequence
from pathlib import Path
from typing import Protocol

from metr_signals.signal import Signal

logger = logging.getLogger(__name__)

# For a signal `type`, the fields of its `data` that stay in the signal when the rest is moved to
# storage: the ones consumers filter on.
RequiredFields = Callable[[str], Collection[str]]

# The size at which a signal's `data` is moved to storage. A local directory has no limit of its
# own; this one stands in for the Signal Stream's.
DIRECTORY_MAX_SIGNAL_BYTES = 1_000_000
# How an address that is not a path begins: a URL's scheme, of two letters or more.
_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]+:")


@dataclasses.dataclass(frozen=True)
class Failure:
    """A signal the destination does not have.

    `retriable`: sending the same signal again could work (the destination was down, full or
    throttling). Otherwise the destination refused the signal, and would again.
    """

    signal: Signal
    retriable: bool
    reason: str


class Exporter(Protocol):
    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        """Send signals, in order. Blocks until the destination has answered.

        Returns a failure for each signal the destination does not have; an empty list means it
        has them all. What "has" means is the exporter's to say (a file: the operating system
        has the bytes). Never called while another call is running.
        """
        ...

    def shutdown(self) -> None: ...


class PayloadStore(Protocol):
    def store(self, payload: bytes) -> str:
        """Keep a payload. Returns the pointer that finds it again, which goes in `dataref`."""
        ...

    def get(self, pointer: str) -> bytes: ...


class Reader(Protocol):
    def read(self) -> AsyncIterator[Signal]:
        """Every signal at the source, in the order it was written."""
        ...


class DirectoryExporter:
    """JSON Lines files in a local directory, a line per signal.

    A file is named by the time the exporter started and a random token, so a directory's files
    sort in the order they were started and two exporters never share a file.

    A write that fails part-way (a full disk) can leave the file ending in the middle of a line.
    The signals whose text is not all in the file are reported as retriable failures, and the
    next write ends that line before it adds its own. So a file can hold a line that is not
    JSON, which `DirectoryReader` passes over, and never holds a signal twice.
    """

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        self._file: io.FileIO | None = None
        self._unended = False  # the file's last line has no newline yet

    def _open(self, path: Path) -> io.FileIO:
        # Unbuffered, so the count each write returns is what is in the file.
        return path.open("ab", buffering=0)

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        failures: list[Failure] = []
        lines: list[bytes] = []
        taken: list[Signal] = []
        for signal in signals:
            try:
                lines.append(signal.to_json().encode() + b"\n")
                taken.append(signal)
            except (TypeError, ValueError) as error:
                failures.append(Failure(signal, False, f"not JSON: {error}"))

        ends_last_line = b"\n" if self._unended else b""
        data = ends_last_line + b"".join(lines)
        written = 0
        try:
            if self._file is None:
                self.directory.mkdir(parents=True, exist_ok=True)
                started = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
                self._file = self._open(self.directory / f"{started}-{uuid.uuid4().hex[:8]}.jsonl")
            while written < len(data):
                written += self._file.write(memoryview(data)[written:])
            self._unended = False
        except OSError as error:
            # Count the signals whose text is all in the file. One that lacks only its newline
            # is there: the next write supplies the newline. The signals after them go again.
            there, end = 0, len(ends_last_line)
            while there < len(lines) and end + len(lines[there]) - 1 <= written:
                end += len(lines[there])
                there += 1
            if written >= len(ends_last_line):
                self._unended = written != end
            failures += [Failure(signal, True, str(error)) for signal in taken[there:]]
        return failures

    def shutdown(self) -> None:
        if self._file is not None:
            if self._unended:
                with contextlib.suppress(OSError):
                    self._file.write(b"\n")
            self._file.close()
            self._file = None


class DirectoryPayloads:
    """Payloads as files in `<directory>/data`, each named by the SHA-256 of its bytes.

    A payload's pointer is its path from the directory, `data/<sha256>.json`, so a directory
    of signals can be moved or copied whole.
    """

    FOLDER = "data"

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    def store(self, payload: bytes) -> str:
        path = self.directory / self.FOLDER / f"{hashlib.sha256(payload).hexdigest()}.json"
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            # Written under another name and then renamed, so a consumer never finds half a payload.
            partial = path.with_name(f"{path.name}.{uuid.uuid4().hex[:8]}.partial")
            try:
                partial.write_bytes(payload)
                partial.replace(path)
            except OSError:
                partial.unlink(missing_ok=True)
                raise
        return f"{self.FOLDER}/{path.name}"

    def get(self, pointer: str) -> bytes:
        folder, _, name = pointer.partition("/")
        if folder != self.FOLDER or not name or "/" in name or name.startswith("."):
            raise ValueError(f"{pointer} is not a payload in this directory")
        return (self.directory / folder / name).read_bytes()


class Offload:
    """An exporter in front of another, for a destination that limits a signal's size.

    A signal whose JSON is longer than `max_signal_bytes` has its `data` stored in `payloads`
    first. It goes on with `dataref` and `datasha256`, and of its `data` only the fields
    `required` names for its `type`, so a consumer can still filter on them. If it is still too
    long with those, it goes on with no `data` at all and a critical log line says so. One that
    is too long even then, or has no `data` to move, is refused, and so is one that is not JSON.
    Every other signal passes through as it is.
    """

    def __init__(
        self, inner: Exporter, max_signal_bytes: int, payloads: PayloadStore, required: RequiredFields | None = None
    ) -> None:
        self.inner = inner
        self.max_signal_bytes = max_signal_bytes
        self.payloads = payloads
        self.required = required

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        failures: list[Failure] = []
        out: list[Signal] = []
        for position, signal in enumerate(signals):
            try:
                too_long = self._too_long(signal)
                data_bytes = signal.data_bytes() if too_long and signal.data is not None else None
            except (TypeError, ValueError) as error:
                failures.append(Failure(signal, False, f"not JSON: {error}"))
                continue
            lighter = signal
            if data_bytes is not None:
                try:
                    pointer = self.payloads.store(data_bytes)
                except OSError as error:
                    # Nothing after it goes either, so the destination gets signals in order.
                    reason = f"a payload could not be stored: {error}"
                    failures += [Failure(later, True, reason) for later in signals[position:]]
                    break
                lighter = signal.without_data(pointer, data_bytes, self.required(signal.type) if self.required else ())
                too_long = self._too_long(lighter)
                if too_long and lighter.data is not None:
                    logger.critical(
                        "%s %s of %s is over %d bytes with only its required fields, and goes without them",
                        signal.type,
                        signal.sequence,
                        signal.source,
                        self.max_signal_bytes,
                    )
                    lighter = signal.without_data(pointer, data_bytes)
                    too_long = self._too_long(lighter)
            if too_long:
                failures.append(Failure(signal, False, f"over {self.max_signal_bytes} bytes without its data"))
                continue
            out.append(lighter)
        # In terms of the signals this exporter was given, which still have their `data`.
        given = {signal.id: signal for signal in signals}
        failures += [
            dataclasses.replace(failure, signal=given[failure.signal.id]) for failure in self.inner.export(out)
        ]
        return failures

    def _too_long(self, signal: Signal) -> bool:
        return len(signal.to_json().encode()) > self.max_signal_bytes

    def shutdown(self) -> None:
        self.inner.shutdown()


class DirectoryReader:
    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    def signals(self, payloads: bool = True) -> Iterator[Signal]:
        """The directory's signals in the order they were written.

        A signal whose `data` was moved to storage comes back with it, unless `payloads` is false.
        """
        store = DirectoryPayloads(self.directory)
        for signal in self._lines():
            if payloads and signal.dataref is not None:
                signal = signal.with_data(store.get(signal.dataref))
            yield signal

    def _lines(self) -> Iterator[Signal]:
        for path in sorted(self.directory.glob("*.jsonl")):
            with path.open("rb") as file:
                for line in file:
                    # An exporter that was killed mid-line leaves a last line cut short, and one
                    # that ran out of disk leaves half a line it ended later. A line cut short is
                    # never JSON (part of a JSON object never is), so it is passed over below. A
                    # whole line without its newline is a signal: the exporter counted it as
                    # written, and was to supply the newline with its next write.
                    if not line.strip():
                        continue
                    try:
                        yield Signal.from_json(line)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue

    async def read(self) -> AsyncIterator[Signal]:
        for signal in self.signals():
            yield signal


def directory_of(address: str | Path) -> str:
    """The local directory an address names: a path as it is, a `file://` URL without the scheme."""
    return str(address).removeprefix("file://")


def open_exporter(address: str, required: RequiredFields | None = None) -> Exporter:
    """The exporter for an address: what takes a signal of any size and gets it to that destination.

    A local directory now, as a path or a `file://` URL. The Signal Stream's address comes with
    the Signal Stream: an address with any other scheme (`s3://…`, `arn:…`), or an empty one, has
    no exporter. `required` says which fields of `data` each `type` keeps when the rest is moved
    to storage.
    """
    directory = directory_of(address)
    if not directory or _SCHEME.match(directory):
        raise NotImplementedError(f"no exporter for {address!r} yet: only a local directory")
    return Offload(DirectoryExporter(directory), DIRECTORY_MAX_SIGNAL_BYTES, DirectoryPayloads(directory), required)


def read_signals(address: str | Path, payloads: bool = True) -> list[Signal]:
    """A local directory's signals, in the order they were written, `data` put back unless `payloads` is false."""
    return list(DirectoryReader(directory_of(address)).signals(payloads))
