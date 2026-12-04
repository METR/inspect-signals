"""Convert a finished Inspect log to signals, and signals to a log. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import NamedTuple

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
    read_eval_log_sample,
    read_eval_log_sample_summaries,
)

from metr_signals.inspect.produce import CallMessage, InspectSignals, Message, SampleEvents, log_producer, name_of
from metr_signals.signal import Signal

_EVENT_LIST = pydantic.TypeAdapter(list[Event])


class _SampleEnd(pydantic.BaseModel):
    """The `data` of a `sample_end` signal, with its sample not yet validated."""

    eval_id: str
    sample: dict[str, object]


class _Ended(NamedTuple):
    sample: dict[str, object]
    stream: list[Signal]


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
    yield signals.sample_end(hooks.SampleEnd(spec.eval_set_id, spec.run_id, spec.eval_id, sample.uuid, sample))


def signals_from_log(path: str | Path, job: str | None = None) -> Iterator[Signal]:
    """Yield the signals of a finished `.eval` log: the task's start, each sample's events and end, the task's end.

    `job` is the Hawk job the log belongs to, if any.
    """
    header = log_header(path)
    spec = header.eval
    signals = InspectSignals(log_producer(spec.eval_id, job))
    yield signals.task_start(hooks.TaskStart(spec.eval_set_id, spec.run_id, spec.eval_id, spec, header.plan))
    # Read one sample at a time, in the log's order, which is the order the samples finished.
    for summary in read_eval_log_sample_summaries(str(path)):
        sample = read_eval_log_sample(str(path), summary.id, summary.epoch, resolve_attachments=True)
        yield from sample_signals(signals, spec, sample)
    yield signals.task_end(hooks.TaskEnd(spec.eval_set_id, spec.run_id, spec.eval_id, header))


def parsed[T](signals: Iterable[Signal], name: str, data_type: type[T]) -> list[T]:
    """Return the `data` of the signals named `name`, validated as `data_type`, in the order given."""
    adapter = pydantic.TypeAdapter(data_type)
    return [adapter.validate_python(signal.data) for signal in signals if name_of(signal) == name]


def _validate_sequences(signals: Iterable[Signal]) -> None:
    """Raise `ValueError` if a `source` is missing a sequence number below its highest."""
    sequences_by_source: dict[str, set[int]] = {}
    for signal in signals:
        sequences_by_source.setdefault(signal.source, set()).add(int(signal.sequence))
    for source, seen in sequences_by_source.items():
        missing = [n for n in range(1, max(seen) + 1) if n not in seen][:5]
        if missing:
            raise ValueError(f"signals {missing} never arrived for {source}")


def final_events(signals: list[Signal]) -> list[Event]:
    """Return a sample's events as its log has them, from the signals of the sample's stream.

    Raise `ValueError` if the stream has a hole.
    """
    _validate_sequences(signals)
    signals = sorted(signals, key=lambda signal: signal.sequence)
    # Only an event's signals have `originid`, Inspect's id for the event.
    data_by_event_uuid = {signal.originid: signal.data for signal in signals if signal.originid is not None}
    message_by_index = {data.index: data.message for data in parsed(signals, "message", Message)}
    call_message_by_index = {data.index: data.message for data in parsed(signals, "call_message", CallMessage)}
    pools = EventsData(
        messages=[message_by_index[index] for index in range(len(message_by_index))],
        calls=[call_message_by_index[index] for index in range(len(call_message_by_index))],
    )
    return expand_events(_EVENT_LIST.validate_python(list(data_by_event_uuid.values())), pools)


def logs_from_signals(signals: Iterable[Signal]) -> list[EvalLog]:
    """Return the log of every task among these signals that has ended, in the order the tasks started.

    Raise `ValueError` if a stream that a log is rebuilt from has a hole.
    """
    stream_by_subject: dict[str, list[Signal]] = {}
    for signal in signals:
        if signal.subject is not None:
            stream_by_subject.setdefault(signal.subject, []).append(signal)
    tasks = [stream for subject, stream in stream_by_subject.items() if subject.startswith("task/")]
    ended_by_eval_id: dict[str, list[_Ended]] = {}
    for subject, stream in stream_by_subject.items():
        if subject.startswith("sample/") and (ends := parsed(stream, "sample_end", _SampleEnd)):
            ended_by_eval_id.setdefault(ends[0].eval_id, []).append(_Ended(ends[0].sample, stream))
    return [_task_log(task, ended_by_eval_id) for task in tasks if parsed(task, "task_end", hooks.TaskEnd)]


def log_from_signals(signals: Iterable[Signal]) -> EvalLog:
    """Return the log `logs_from_signals` rebuilds. Raise `ValueError` unless the signals are about one ended task."""
    logs = logs_from_signals(signals)
    if len(logs) != 1:
        raise ValueError(f"signals of {len(logs)} tasks that ended; logs_from_signals rebuilds each of them")
    return logs[0]


def _task_log(task: list[Signal], ended_by_eval_id: dict[str, list[_Ended]]) -> EvalLog:
    _validate_sequences(task)
    log = parsed(task, "task_end", hooks.TaskEnd)[-1].log
    ended_samples = ended_by_eval_id.get(log.eval.eval_id, [])
    log.samples = [_with_events(ended.sample, ended.stream) for ended in ended_samples]
    return log


def _with_events(sample: dict[str, object], stream: list[Signal]) -> EvalSample:
    # Validate the sample together with its events: Inspect resolves a timeline's event ids against them.
    return EvalSample.model_validate({**sample, "events": final_events(stream)})


def sample_from_signals(signals: list[Signal]) -> EvalSample:
    """Return the sample that a sample's stream rebuilds. Raise `ValueError` if the stream has no `sample_end`."""
    ends = parsed(signals, "sample_end", _SampleEnd)
    if not ends:
        raise ValueError(f"{signals[0].subject} has no sample_end")
    return _with_events(ends[0].sample, signals)
