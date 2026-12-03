"""Check that a finished log survives conversion to signals and back. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import dataclasses
from collections import Counter
from pathlib import Path
from typing import TypedDict

import pydantic
from inspect_ai.log import read_eval_log_sample, read_eval_log_sample_summaries
from pydantic import JsonValue

from metr_signals.inspect.compare import differences
from metr_signals.inspect.convert import log_header, sample_from_signals
from metr_signals.inspect.produce import InspectSignals, SampleEvents, TaskEnd, jsonable_python, log_producer, name_of
from metr_signals.signal import Signal, decode_data

# What a log or sample that cannot be converted raises. pydantic's `ValidationError` is a `ValueError`.
CONVERSION_ERRORS = (ValueError,)


class LogCheck(TypedDict):
    file: str
    written_by_inspect: str | None
    status: str
    samples: int
    samples_without_uuid: int
    samples_that_differ: int
    samples_that_failed: int
    signals: int
    signal_bytes: int
    largest_signal_bytes: int
    signals_by_type: dict[str, int]
    header_differing_paths: dict[str, int]
    differing_paths: dict[str, int]
    errors: dict[str, int]
    sample_fields_seen: dict[str, int]


def passed(check: LogCheck) -> bool:
    """Return True if the header and every sample came back the same. A sample with no uuid counts as a failure."""
    return not (
        check["samples_that_differ"]
        or check["samples_that_failed"]
        or check["samples_without_uuid"]
        or check["header_differing_paths"]
    )


@dataclasses.dataclass
class _Tally:
    signals: int = 0
    signal_bytes: int = 0
    largest_signal_bytes: int = 0
    signals_by_type: Counter[str] = dataclasses.field(default_factory=lambda: Counter[str]())

    def through_json(self, signal: Signal) -> Signal:
        """Count the signal and return it parsed from its JSON line, as a consumer receives it."""
        line = signal.to_json()
        size = len(line.encode())
        self.signals += 1
        self.signal_bytes += size
        self.largest_signal_bytes = max(self.largest_signal_bytes, size)
        self.signals_by_type[name_of(signal)] += 1
        return Signal.from_json(line)


def _paths(original: dict[str, JsonValue], rebuilt: dict[str, JsonValue]) -> Counter[str]:
    return Counter(difference.path for difference in differences(original, rebuilt))


def reason(error: BaseException) -> str:
    """Return one line that says why a log or sample failed. pydantic's own message quotes values, so leave it out."""
    if isinstance(error, pydantic.ValidationError):
        return f"ValidationError: {error.error_count()} in {error.title}"
    return f"{type(error).__name__}: {str(error).partition('\n')[0][:120]}"


def check_log(path: str | Path) -> LogCheck:
    """Convert an `.eval` log to signals and back, one sample at a time, and return what differs.

    The result holds counts and field paths. Raise `ValueError` for any other log format.
    """
    header = log_header(path)
    spec = header.eval
    signals = InspectSignals(log_producer(spec.eval_id), spec.run_id, spec.eval_set_id)
    tally = _Tally()
    counts: Counter[str] = Counter()
    differing: Counter[str] = Counter()
    errors: Counter[str] = Counter()
    fields_seen: Counter[str] = Counter()

    tally.through_json(signals.task_start(spec, header.plan))
    task_end = tally.through_json(signals.task_end(header))
    rebuilt_header = TaskEnd.model_validate(decode_data(task_end.data or {})).log
    header_paths = _paths(jsonable_python(header), jsonable_python(rebuilt_header))

    for summary in read_eval_log_sample_summaries(str(path)):
        counts["samples"] += 1
        try:
            sample = read_eval_log_sample(str(path), summary.id, summary.epoch, resolve_attachments=True)
            if sample.uuid is None:
                counts["without_uuid"] += 1
                continue
            events = SampleEvents(signals, sample.uuid)
            stream = [tally.through_json(s) for event in sample.events for s in events.signals(event)]
            stream.append(tally.through_json(signals.sample_end(spec.eval_id, sample)))
            original = jsonable_python(sample)
            fields_seen.update(field for field, value in original.items() if value not in (None, [], {}))
            paths = _paths(original, jsonable_python(sample_from_signals(stream)))
        except CONVERSION_ERRORS as error:
            counts["failed"] += 1
            errors[reason(error)] += 1
            continue
        if paths:
            counts["differ"] += 1
            differing.update(paths)

    return LogCheck(
        file=Path(path).name,
        written_by_inspect=(spec.packages or {}).get("inspect_ai"),
        status=header.status,
        samples=counts["samples"],
        samples_without_uuid=counts["without_uuid"],
        samples_that_differ=counts["differ"],
        samples_that_failed=counts["failed"],
        signals=tally.signals,
        signal_bytes=tally.signal_bytes,
        largest_signal_bytes=tally.largest_signal_bytes,
        signals_by_type=dict(tally.signals_by_type),
        header_differing_paths=dict(header_paths),
        differing_paths=dict(differing),
        errors=dict(errors),
        sample_fields_seen=dict(fields_seen),
    )
