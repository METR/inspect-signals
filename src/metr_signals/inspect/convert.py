"""A finished Inspect log to signals, and signals back to an Inspect log."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import pydantic
from inspect_ai.event import Event
from inspect_ai.log import (
    EvalLog,
    EvalSample,
    EventsData,
    expand_events,
    read_eval_log,
    read_eval_log_sample,
    read_eval_log_sample_summaries,
)
from inspect_ai.model import ChatMessage

from metr_signals.inspect.produce import NOT_EVENTS, InspectSignals, SampleEvents, log_producer, name_of
from metr_signals.signal import Signal, decode_data

_events = pydantic.TypeAdapter(list[Event])
_messages = pydantic.TypeAdapter(list[ChatMessage])


def signals_from_log(path: str | Path, job: str | None = None) -> Iterator[Signal]:
    """Every signal a finished log holds: task start, each sample's events and end, task end.

    `job` is the Hawk job the log belongs to, if it has one; Inspect does not know.
    """
    header = read_eval_log(str(path), header_only=True)
    spec = header.eval
    signals = InspectSignals(log_producer(spec.eval_id, job), spec.run_id, spec.eval_set_id)
    yield signals.task_start(spec, header.plan)
    # One sample in memory at a time, in the order the log lists them (the order they finished).
    for summary in read_eval_log_sample_summaries(str(path)):
        sample = read_eval_log_sample(str(path), summary.id, summary.epoch, resolve_attachments=True)
        if sample.uuid is None:
            raise ValueError(f"sample {sample.id} epoch {sample.epoch} has no uuid")
        events = SampleEvents(signals, sample.uuid)
        for event in sample.events:
            yield from events.signals(event)
        yield signals.sample_end(spec.eval_id, sample)
    yield signals.task_end(header)


def _data(signal: Signal) -> dict[str, Any]:
    if signal.data is None or signal.dataref is not None:
        raise ValueError(f"signal {signal.id} does not have its data here (it was moved to storage)")
    data: dict[str, Any] = decode_data(signal.data)
    return data


def _in_index_order(signals: list[Signal], name: str) -> list[Any]:
    """The `data` of a sample's `message` or `call_message` signals as a list, by their index."""
    entries = {_data(s)["index"]: _data(s)["message"] for s in signals if name_of(s) == name}
    missing = [i for i in range(len(entries)) if i not in entries]
    if missing:
        raise ValueError(f"{name} signals {missing[:5]} never arrived for {signals[0].subject}")
    return [entries[i] for i in range(len(entries))]


def _no_gaps(signals: list[Signal]) -> None:
    """Raise unless each `source` among these signals counts 1, 2, 3 with nothing missing.

    A stream has a gap where its destination refused a signal. A log rebuilt from the rest
    would be short an event, or a sample, with nothing to say so.
    """
    numbers: dict[str, set[int]] = {}
    for signal in signals:
        numbers.setdefault(signal.source, set()).add(int(signal.sequence))
    for source, seen in numbers.items():
        missing = [n for n in range(1, max(seen) + 1) if n not in seen]
        if missing:
            raise ValueError(f"signals {missing[:5]} never arrived for {source}")


def final_events(signals: list[Signal]) -> list[Event]:
    """A sample's events as the log holds them, from that sample's signals alone.

    Takes the last attempt (everything after the last attempt that ended with a retry). For each
    Inspect event it keeps the place of the first signal and the `data` of the last, since an event
    is written when it is recorded and again when it completes. Then it puts the conversation
    back into the model events.

    Raises if the sample's stream has a gap.
    """
    _no_gaps(signals)
    signals = sorted(signals, key=lambda s: s.sequence)
    retried = [i for i, s in enumerate(signals) if name_of(s) == "sample_attempt_end" and _data(s)["will_retry"]]
    last_attempt = signals[retried[-1] + 1 :] if retried else signals

    latest: dict[str, dict[str, Any]] = {}
    for signal in last_attempt:
        if name_of(signal) not in NOT_EVENTS:
            if signal.originid is None:
                raise ValueError(f"event signal {signal.id} has no originid")
            latest[signal.originid] = _data(signal)

    # A message's index is its name for the whole sample, whichever attempt first sent it.
    pools = EventsData(
        messages=_messages.validate_python(_in_index_order(signals, "message")),
        calls=_in_index_order(signals, "call_message"),
    )
    return expand_events(_events.validate_python(list(latest.values())), pools)


def logs_from_signals(signals: Iterable[Signal]) -> list[EvalLog]:
    """Rebuild the log of every task these signals are about that has ended, in the order the tasks started.

    When `eval_set()` retries a task, or a restarted runner picks it up again, Inspect gives the
    new attempt a new eval id, runs only the samples that are not already in the log, and writes
    one log holding the earlier attempt's samples and the new ones. So a task's log is: its last
    task end, and for every sample id and epoch the last sample that ended, across all of the
    task's attempts.

    A restarted runner is a new source with its own numbering, so `sequence` cannot order one
    attempt against another. The order the signals are given in (the order they were written) does.

    Raises if a stream a log is rebuilt from has a gap.
    """
    by_subject: dict[str, list[Signal]] = {}
    for signal in signals:
        if signal.subject is not None:
            by_subject.setdefault(signal.subject, []).append(signal)
    tasks = [group for subject, group in by_subject.items() if subject.startswith("task/")]
    return [_task_log(task, by_subject) for task in tasks if any(name_of(s) == "task_end" for s in task)]


def log_from_signals(signals: Iterable[Signal]) -> EvalLog:
    """`logs_from_signals` for signals that are about one task."""
    logs = logs_from_signals(signals)
    if len(logs) != 1:
        raise ValueError(f"signals of {len(logs)} tasks that ended; logs_from_signals rebuilds each of them")
    return logs[0]


def _task_log(task: list[Signal], by_subject: dict[str, list[Signal]]) -> EvalLog:
    _no_gaps(task)  # each sample's own stream is checked by `final_events`
    log = EvalLog.model_validate(_data([s for s in task if name_of(s) == "task_end"][-1])["log"])

    # Each attempt at the task has its own eval id; the task's start signals give their order.
    starts = [s for s in task if name_of(s) == "task_start"]
    attempt_of = {_data(s)["eval_id"]: n for n, s in enumerate(starts)}

    latest: dict[tuple[str | int, int], tuple[dict[str, Any], list[Signal]]] = {}
    for subject, group in by_subject.items():
        ends = [_data(s) for s in group if name_of(s) == "sample_end"]
        if subject.startswith("sample/") and ends and ends[0]["eval_id"] in attempt_of:
            end = ends[0]
            key = (end["sample"]["id"], end["sample"]["epoch"])
            if key not in latest or attempt_of[end["eval_id"]] > attempt_of[latest[key][0]["eval_id"]]:
                latest[key] = (end, group)

    samples: list[EvalSample] = []
    for end, group in latest.values():
        # The events go in before validation: a sample's timelines name events by uuid, and
        # Inspect resolves those names against the sample's events while it validates.
        samples.append(EvalSample.model_validate({**end["sample"], "events": final_events(group)}))
    log.samples = samples
    return log
