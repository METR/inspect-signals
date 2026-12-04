"""Check that a finished log survives conversion to signals and back. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import TypedDict

import pydantic
from inspect_ai.log import read_eval_log_sample, read_eval_log_sample_summaries

from metr_signals.inspect.compare import differing_paths
from metr_signals.inspect.convert import decoded_data, log_header, sample_from_signals, sample_signals
from metr_signals.inspect.produce import InspectSignals, TaskEnd, jsonable, log_producer
from metr_signals.signal import Signal


class LogCheck(TypedDict):
    file: str
    samples: int
    differing_samples: int
    failed_samples: int
    signals: int
    header_differing_paths: dict[str, int]
    differing_paths: dict[str, int]
    errors: dict[str, int]


def passed(check: LogCheck) -> bool:
    """Return True if the header and every sample came back the same."""
    return not (check["differing_samples"] or check["failed_samples"] or check["header_differing_paths"])


def reason(error: BaseException) -> str:
    """Return one line that says why a log or sample failed. pydantic's own message quotes values, so leave it out."""
    if isinstance(error, pydantic.ValidationError):
        return f"ValidationError: {error.error_count()} in {error.title}"
    return f"{type(error).__name__}: {str(error).partition('\n')[0][:120]}"


def _through_json(signal: Signal) -> Signal:
    return Signal.from_json(signal.to_json())


def check_log(path: str | Path) -> LogCheck:
    """Convert an `.eval` log to signals and back, one sample at a time, and return what differs.

    The result holds counts and field paths. Raise `ValueError` for any other log format.
    """
    header = log_header(path)
    spec = header.eval
    signals = InspectSignals(log_producer(spec.eval_id), spec.run_id, spec.eval_set_id)
    counts: Counter[str] = Counter()
    differing: Counter[str] = Counter()
    errors: Counter[str] = Counter()

    task_end = _through_json(signals.task_end(header))
    rebuilt_header = TaskEnd.model_validate(decoded_data(task_end)).log
    header_paths = differing_paths(jsonable(header), jsonable(rebuilt_header))

    for summary in read_eval_log_sample_summaries(str(path)):
        counts["samples"] += 1
        try:
            sample = read_eval_log_sample(str(path), summary.id, summary.epoch, resolve_attachments=True)
            stream = [_through_json(signal) for signal in sample_signals(signals, spec.eval_id, sample)]
            paths = differing_paths(jsonable(sample), jsonable(sample_from_signals(stream)))
        except ValueError as error:  # includes pydantic's `ValidationError`
            counts["failed"] += 1
            errors[reason(error)] += 1
            continue
        counts["signals"] += len(stream)
        if paths:
            counts["differing"] += 1
            differing.update(paths)

    return LogCheck(
        file=Path(path).name,
        samples=counts["samples"],
        differing_samples=counts["differing"],
        failed_samples=counts["failed"],
        signals=counts["signals"],
        header_differing_paths=dict(header_paths),
        differing_paths=dict(differing),
        errors=dict(errors),
    )
