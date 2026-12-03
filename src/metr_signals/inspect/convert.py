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
            raise ValueError(f"sample {sample.id} epoch {sample.epoch} has no uuid: written before Inspect 0.3.70")
        events = SampleEvents(signals, sample.uuid)
        for event in sample.events:
            yield from events.signals(event)
        yield signals.sample_end(spec.eval_id, sample)
    yield signals.task_end(header)


def _data(signal: Signal) -> dict[str, Any]:
    if signal.data is None or signal.dataref is not None:
        raise ValueError(f"signal {signal.id} does not have its data here")
    data: dict[str, Any] = decode_data(signal.data)
    return data


def _named(signals: Iterable[Signal], name: str) -> list[dict[str, Any]]:
    """The `data` of the signals of one type, in the order given."""
    return [_data(signal) for signal in signals if name_of(signal) == name]


def _refuse_holes(signals: Iterable[Signal]) -> None:
    """Raise unless each `source` among these signals counts 1, 2, 3 up to its last with none missing.

    A hole is a lost signal. This cannot see a lost tail, the signals after the last of a stream
    that arrived; `_refuse_a_lost_end` catches that for a sample whose task went on to succeed.
    """
    numbers: dict[str, set[int]] = {}
    for signal in signals:
        numbers.setdefault(signal.source, set()).add(int(signal.sequence))
    for source, seen in numbers.items():
        missing = [n for n in range(1, max(seen) + 1) if n not in seen]
        if missing:
            raise ValueError(f"signals {missing[:5]} never arrived for {source}")


def _in_index_order(signals: list[Signal], name: str) -> list[Any]:
    """A sample's messages of one kind (`message` or `call_message`), each at its index."""
    messages = {data["index"]: data["message"] for data in _named(signals, name)}
    missing = [index for index in range(len(messages)) if index not in messages]
    if missing:
        raise ValueError(f"{name} signals {missing[:5]} never arrived for {signals[0].subject}")
    return [messages[index] for index in range(len(messages))]


def final_events(signals: list[Signal]) -> list[Event]:
    """A sample's events as the log holds them, from that sample's signals alone.

    Takes the last attempt: everything after the last attempt that ended with a retry. An event
    is written when it is recorded and again when it completes, so each keeps the place of its
    first signal and the `data` of its last. Then the conversation goes back into the model events.

    Raises if the sample's stream has a hole.
    """
    _refuse_holes(signals)
    signals = sorted(signals, key=lambda signal: signal.sequence)
    retried = [i for i, s in enumerate(signals) if name_of(s) == "sample_attempt_end" and _data(s)["will_retry"]]
    latest: dict[str, dict[str, Any]] = {}
    for signal in signals[retried[-1] + 1 :] if retried else signals:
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
    """The log of every task these signals are about that has ended, in the order the tasks started.

    When `eval_set()` retries a task, or a restarted runner picks it up again, the new attempt has
    a new eval id and runs only the samples not already logged, and Inspect writes one log with
    both attempts' samples. So a task's log is its last task end and, for each sample id and
    epoch, the last sample that ended. Attempts are ordered by the order the signals are given in
    (the order written): each has its own sources, so `sequence` cannot order them.

    Raises if a stream a log is rebuilt from has a hole, or has lost its end.
    """
    by_subject: dict[str, list[Signal]] = {}
    for signal in signals:
        if signal.subject is not None:
            by_subject.setdefault(signal.subject, []).append(signal)
    tasks = [group for subject, group in by_subject.items() if subject.startswith("task/")]
    samples = [group for subject, group in by_subject.items() if subject.startswith("sample/")]
    attempts = [start["eval_id"] for task in tasks for start in _named(task, "task_start")]
    only_attempt = attempts[0] if len(attempts) == 1 else None
    return [_task_log(task, samples, only_attempt) for task in tasks if _named(task, "task_end")]


def log_from_signals(signals: Iterable[Signal]) -> EvalLog:
    """`logs_from_signals` for signals that are about one task."""
    logs = logs_from_signals(signals)
    if len(logs) != 1:
        raise ValueError(f"signals of {len(logs)} tasks that ended; logs_from_signals rebuilds each of them")
    return logs[0]


def _refuse_a_lost_end(sample: list[Signal], succeeded: set[str], only_attempt: str | None) -> None:
    """Raise for a sample stream with no `sample_end` whose attempt at the task ended with success.

    Inspect ends every sample of a task that succeeds, so there the stream's tail never arrived.
    A killed or failed attempt leaves such streams honestly. The attempt is the one the sample's
    `sample_attempt_start` names, or the only one there is.
    """
    starts = _named(sample, "sample_attempt_start")
    if (starts[-1]["eval_id"] if starts else only_attempt) in succeeded:
        raise ValueError(f"{sample[0].subject} has no sample_end, though its task ended with success")


def _task_log(task: list[Signal], samples: list[list[Signal]], only_attempt: str | None) -> EvalLog:
    _refuse_holes(task)  # each sample's own stream is checked by `final_events`
    ends = _named(task, "task_end")
    succeeded = {end["eval_id"] for end in ends if end["log"]["status"] == "success"}
    # Each attempt at the task has its own eval id; the task's start signals give their order.
    attempt_of = {start["eval_id"]: n for n, start in enumerate(_named(task, "task_start"))}

    latest: dict[tuple[str | int, int], tuple[int, dict[str, Any], list[Signal]]] = {}
    for sample in samples:
        sample_ends = _named(sample, "sample_end")
        if not sample_ends:
            _refuse_a_lost_end(sample, succeeded, only_attempt)
        elif (attempt := attempt_of.get(sample_ends[0]["eval_id"])) is not None:
            key = (sample_ends[0]["sample"]["id"], sample_ends[0]["sample"]["epoch"])
            if key not in latest or attempt > latest[key][0]:
                latest[key] = (attempt, sample_ends[0], sample)

    log = EvalLog.model_validate(ends[-1]["log"])
    # The events go in before validation: a sample's timelines name events by uuid, and Inspect
    # resolves those names against the sample's events while it validates.
    log.samples = [
        EvalSample.model_validate({**end["sample"], "events": final_events(sample)})
        for _, end, sample in latest.values()
    ]
    return log
