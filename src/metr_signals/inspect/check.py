"""Check a finished log sample by sample: Inspect to signals to Inspect, with nothing lost.

Made to run over many real logs. One sample is in memory at a time and nothing is written. Every
signal goes through its JSON form on the way, as it would in a file or on the Signal Stream. The
result holds counts and field paths only, never values from the log.
"""

from __future__ import annotations

import dataclasses
from collections import Counter
from pathlib import Path
from typing import Any, TypedDict

import pydantic
from inspect_ai.log import EvalLog, EvalSample, read_eval_log_sample, read_eval_log_sample_summaries

from metr_signals.inspect.compare import differences
from metr_signals.inspect.convert import final_events, log_header
from metr_signals.inspect.produce import InspectSignals, SampleEvents, jsonable_python, log_producer, name_of
from metr_signals.signal import Signal, decode_data

# What a sample that cannot be converted or rebuilt raises: bad or unexpected data in the log
# (pydantic's ValidationError is a ValueError), or a field this code assumed and didn't find.
CONVERSION_ERRORS = (ValueError, KeyError, TypeError, IndexError, AttributeError)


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
    """Whether every sample of the log came back the same. A sample with no uuid cannot be a stream, so it counts against."""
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
    largest: int = 0
    by_type: Counter[str] = dataclasses.field(default_factory=lambda: Counter[str]())

    def through_json(self, signal: Signal) -> Signal:
        """Count the signal, and return it as a consumer gets it. `to_json` refuses what is not strict JSON."""
        line = signal.to_json()
        size = len(line.encode())
        self.signals += 1
        self.signal_bytes += size
        self.largest = max(self.largest, size)
        self.by_type[name_of(signal)] += 1
        return Signal.from_json(line)


def _paths(a: Any, b: Any) -> Counter[str]:
    return Counter(path for path, _, _ in differences(a, b))


def reason(error: BaseException) -> str:
    """Why a log or a sample failed, in a line that holds no value from the log: pydantic's own message quotes its input."""
    if isinstance(error, pydantic.ValidationError):
        return f"ValidationError: {error.error_count()} in {error.title}"
    return f"{type(error).__name__}: {str(error).partition('\n')[0][:120]}"


def check_log(path: str | Path) -> LogCheck:
    """The check of one `.eval` log. Raises `ValueError` for any other format."""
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
    rebuilt_header = EvalLog.model_validate(decode_data(task_end.data)["log"])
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
            end = tally.through_json(signals.sample_end(spec.eval_id, sample))
            ended: dict[str, Any] = decode_data(end.data)["sample"]
            rebuilt = EvalSample.model_validate({**ended, "events": final_events([*stream, end])})
            original: dict[str, Any] = jsonable_python(sample)
            fields_seen.update(key for key, value in original.items() if value not in (None, [], {}))
            paths = _paths(original, jsonable_python(rebuilt))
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
        largest_signal_bytes=tally.largest,
        signals_by_type=dict(tally.by_type),
        header_differing_paths=dict(header_paths),
        differing_paths=dict(differing),
        errors=dict(errors),
        sample_fields_seen=dict(fields_seen),
    )
