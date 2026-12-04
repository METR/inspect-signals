"""Convert a finished Inspect log to signals. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

from inspect_ai import hooks
from inspect_ai.log import EvalLog, EvalSample, EvalSpec, read_eval_log, read_eval_log_samples

from metr_signals.inspect.produce import InspectSignals, SampleEvents, log_producer
from metr_signals.signal import Signal


def log_header(path: str | Path) -> EvalLog:
    """Return an `.eval` log's header. Raise `ValueError` for any other format: a `.json` log's header has no `reductions`."""
    if not str(path).endswith(".eval"):
        raise ValueError(f"{path} is not an .eval log, the only format that is converted")
    return read_eval_log(str(path), header_only=True)


def sample_signals(signals: InspectSignals, spec: EvalSpec, sample: EvalSample) -> Iterator[Signal]:
    """Yield a finished sample's signals: its events and messages, then its end. Raise `ValueError` if it has no uuid."""
    if sample.uuid is None:
        raise ValueError(f"sample {sample.id} epoch {sample.epoch} has no uuid: written before Inspect 0.3.70")
    events = SampleEvents(signals, sample.uuid)
    for event in sample.events:
        yield from events.signals(event)
    yield signals.sample_end(
        hooks.SampleEnd(
            eval_set_id=spec.eval_set_id, run_id=spec.run_id, eval_id=spec.eval_id, sample_id=sample.uuid, sample=sample
        )
    )


def signals_from_log(path: str | Path) -> Iterator[Signal]:
    """Yield the signals of a finished `.eval` log: the task's start, each sample's events and end, the task's end."""
    header = log_header(path)
    spec = header.eval
    signals = InspectSignals(log_producer(spec.eval_id))
    yield signals.task_start(
        hooks.TaskStart(
            eval_set_id=spec.eval_set_id, run_id=spec.run_id, eval_id=spec.eval_id, spec=spec, plan=header.plan
        )
    )
    for sample in read_eval_log_samples(str(path), all_samples_required=False, resolve_attachments=True):
        yield from sample_signals(signals, spec, sample)
    yield signals.task_end(
        hooks.TaskEnd(eval_set_id=spec.eval_set_id, run_id=spec.run_id, eval_id=spec.eval_id, log=header)
    )
