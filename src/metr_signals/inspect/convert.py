"""Convert a finished Inspect log to signals, and signals to a log. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator
from pathlib import Path

import pydantic
from inspect_ai import hooks
from inspect_ai.event import Event
from inspect_ai.log import (
    EvalLog,
    EvalSample,
    EvalSpec,
    EventsData,
    expand_events,
    read_eval_log,
    read_eval_log_samples,
)

from metr_signals.inspect.produce import CallMessage, InspectSignals, Message, SampleEvents, log_producer, name_of
from metr_signals.signal import Signal

_EVENT_LIST = pydantic.TypeAdapter(list[Event])
_ATTEMPT_END = pydantic.TypeAdapter(hooks.SampleAttemptEnd)


class _SampleEnd(pydantic.BaseModel):
    """The `data` of a `sample_end` signal, with its sample not yet validated."""

    eval_id: str
    sample: dict[str, object]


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
    """Yield a finished log in order. If conversion fails, earlier signals have already been yielded."""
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


def parse_data[T](signals: Iterable[Signal], name: str, data_type: type[T]) -> list[T]:
    """Return the `data` of the signals named `name`, validated as `data_type`, in the order given."""
    adapter = pydantic.TypeAdapter(data_type)
    return [adapter.validate_python(signal.data) for signal in signals if name_of(signal) == name]


def _validate_sequences(signals: Iterable[Signal]) -> None:
    """Raise `ValueError` if a `source` is missing a sequence number below its highest."""
    sequences_by_source: dict[str, set[int]] = {}
    for signal in signals:
        sequences_by_source.setdefault(signal.source, set()).add(int(signal.sequence))
    for source, seen in sequences_by_source.items():
        if len(seen) < max(seen):
            raise ValueError(f"{max(seen) - len(seen)} signals never arrived for {source}")


def final_events(signals: list[Signal]) -> list[Event]:
    """Return a sample's events as its log has them, from the signals of the sample's stream.

    Raise `ValueError` if the stream has a hole.
    """
    _validate_sequences(signals)
    signals = sorted(signals, key=lambda signal: signal.sequence)
    # A retry resets the events, but message indexes span all attempts.
    events: dict[str, object] = {}
    for signal in signals:
        if signal.originid is not None:
            events[signal.originid] = signal.data
        elif name_of(signal) == "sample_attempt_end" and _ATTEMPT_END.validate_python(signal.data).will_retry:
            events.clear()
    message_by_index = {data.index: data.message for data in parse_data(signals, "message", Message)}
    call_message_by_index = {data.index: data.message for data in parse_data(signals, "call_message", CallMessage)}
    pools = EventsData(
        messages=[message_by_index[index] for index in range(len(message_by_index))],
        calls=[call_message_by_index[index] for index in range(len(call_message_by_index))],
    )
    return expand_events(_EVENT_LIST.validate_python(list(events.values())), pools)


def logs_from_signals(signals: Iterable[Signal]) -> list[EvalLog]:
    """Return the log of every task among these signals that has ended, in the order the tasks started.

    Keep the latest sample per id and epoch through the last completed eval, including samples
    recovered from earlier interrupted runs. Raise `ValueError` on a gap in a required stream.
    """
    tasks: dict[str, list[Signal]] = defaultdict(list)
    samples: dict[str, list[Signal]] = defaultdict(list)
    by_eval: dict[str, list[list[Signal]]] = defaultdict(list)
    for signal in signals:
        if signal.subject and signal.subject.startswith("task/"):
            tasks[signal.subject].append(signal)
        elif signal.subject:
            # A retry's converted log can repeat a sample UUID under a new source.
            stream = samples[signal.source]
            stream.append(signal)
            if name_of(signal) == "sample_end":
                by_eval[_SampleEnd.model_validate(signal.data).eval_id].append(stream)

    logs: list[EvalLog] = []
    for task in tasks.values():
        completed = {end.eval_id: end.log for end in parse_data(task, "task_end", hooks.TaskEnd)}
        if not completed:
            continue
        _validate_sequences(task)
        # Inspect orders retries by creation time, even when they finish in the same second.
        task.sort(key=lambda signal: (signal.time, signal.sequence))
        starts = parse_data(task, "task_start", hooks.TaskStart)
        while starts and starts[-1].eval_id not in completed:
            starts.pop()
        if not starts:
            raise ValueError("no completed eval has a matching task_start")
        log = completed[starts[-1].eval_id]
        latest: dict[tuple[int | str, int], EvalSample] = {}
        for start in starts:
            for stream in by_eval[start.eval_id]:
                sample = sample_from_signals(stream)
                latest[(sample.id, sample.epoch)] = sample
        log.samples = list(latest.values())
        logs.append(log)
    return logs


def log_from_signals(signals: Iterable[Signal]) -> EvalLog:
    """Return the log `logs_from_signals` rebuilds. Raise `ValueError` unless the signals are about one ended task."""
    logs = logs_from_signals(signals)
    if len(logs) != 1:
        raise ValueError(f"signals of {len(logs)} tasks that ended; logs_from_signals rebuilds each of them")
    return logs[0]


def sample_from_signals(stream: list[Signal]) -> EvalSample:
    """Return the sample that a sample's stream rebuilds. Raise `ValueError` unless the stream has one `sample_end`."""
    [end] = parse_data(stream, "sample_end", _SampleEnd)
    # Validate the sample together with its events: Inspect resolves a timeline's event ids against them.
    return EvalSample.model_validate({**end.sample, "events": final_events(stream)})
