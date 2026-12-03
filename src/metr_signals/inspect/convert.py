"""A finished Inspect log to signals."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

from inspect_ai.log import EvalLog, read_eval_log, read_eval_log_sample, read_eval_log_sample_summaries

from metr_signals.inspect.produce import InspectSignals, SampleEvents, log_producer
from metr_signals.signal import Signal


def log_header(path: str | Path) -> EvalLog:
    """An `.eval` log's header. Raises for any other format: a `.json` log's header read has no `reductions`."""
    if not str(path).endswith(".eval"):
        raise ValueError(f"{path} is not an .eval log, the only format that is converted")
    return read_eval_log(str(path), header_only=True)


def signals_from_log(path: str | Path, job: str | None = None) -> Iterator[Signal]:
    """Every signal a finished `.eval` log holds: task start, each sample's events and end, task end.

    `job` is the Hawk job the log belongs to, if it has one; Inspect does not know.
    """
    header = log_header(path)
    spec = header.eval
    signals = InspectSignals(log_producer(spec.eval_id, job), spec.run_id, spec.eval_set_id)
    yield signals.task_start(spec, header.plan)
    # One sample in memory at a time, in the order the log lists them (the order they finished).
    for summary in read_eval_log_sample_summaries(str(path)):
        sample = read_eval_log_sample(str(path), summary.id, summary.epoch, resolve_attachments=True)
        if sample.uuid is None:
            raise ValueError(f"sample {sample.id} epoch {sample.epoch} has no uuid: written before Inspect 0.3.70")
        events = SampleEvents(signals, sample.uuid)
        for event in sample.events:
            yield from events.signals(event)
        yield signals.sample_end(spec.eval_id, sample)
    yield signals.task_end(header)
