"""Check that a finished log survives conversion to signals and back. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from pathlib import Path

import pydantic
from inspect_ai import hooks
from inspect_ai.log import read_eval_log_sample, read_eval_log_sample_summaries

from metr_signals.inspect.compare import differing_paths
from metr_signals.inspect.convert import log_header, parse_data, sample_from_signals, sample_signals
from metr_signals.inspect.produce import InspectSignals, jsonable, log_producer
from metr_signals.signal import Signal


class LogCheck(pydantic.BaseModel):
    """What differs after one log is converted to signals and back: counts and field paths."""

    file: str
    samples: int = 0
    differing_samples: int = 0
    failed_samples: int = 0
    signals: int = 0
    header_differing_paths: Counter[str] = pydantic.Field(default_factory=Counter[str])
    differing_paths: Counter[str] = pydantic.Field(default_factory=Counter[str])
    errors: Counter[str] = pydantic.Field(default_factory=Counter[str])

    @property
    def passed(self) -> bool:
        """True if the header and every sample came back the same."""
        return not (self.differing_samples or self.failed_samples or self.header_differing_paths)


def reason(error: BaseException) -> str:
    """Return one line that says why a log or sample failed. pydantic's own message quotes values, so leave it out."""
    if isinstance(error, pydantic.ValidationError):
        return f"ValidationError: {error.error_count()} in {error.title}"
    return f"{type(error).__name__}: {str(error).partition('\n')[0][:120]}"


def _reparse(signal: Signal) -> Signal:
    return Signal.from_json(signal.to_json())


def _read[T, **P](reader: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
    """Inspect exposes errors from each archive format and codec. Normalize only reads."""
    try:
        return reader(*args, **kwargs)
    except Exception as error:
        raise ValueError(f"Inspect read failed: {reason(error)}") from error


def check_log(path: str | Path) -> LogCheck:
    """Convert an `.eval` log to signals and back, one sample at a time, and return what differs.

    Raise `ValueError` for any other log format.
    """
    header = _read(log_header, path)
    spec = header.eval
    summaries = _read(read_eval_log_sample_summaries, path)
    signals = InspectSignals(log_producer(spec.eval_id))
    check = LogCheck(file=Path(path).name, samples=len(summaries))

    task_end_data = hooks.TaskEnd(eval_set_id=spec.eval_set_id, run_id=spec.run_id, eval_id=spec.eval_id, log=header)
    task_end = signals.task_end(task_end_data)
    [rebuilt] = parse_data([_reparse(task_end)], "task_end", hooks.TaskEnd)
    check.header_differing_paths = differing_paths(jsonable(header), jsonable(rebuilt.log))

    for summary in summaries:
        try:
            sample = _read(read_eval_log_sample, path, summary.id, summary.epoch, resolve_attachments=True)
            stream = [_reparse(signal) for signal in sample_signals(signals, spec, sample)]
            paths = differing_paths(jsonable(sample), jsonable(sample_from_signals(stream)))
        except ValueError as error:
            check.failed_samples += 1
            check.errors[reason(error)] += 1
            continue
        check.signals += len(stream)
        check.differing_samples += bool(paths)
        check.differing_paths.update(paths)
    return check
