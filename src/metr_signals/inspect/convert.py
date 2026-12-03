"""A finished Inspect log to signals, and signals back to an Inspect log."""

from __future__ import annotations

import itertools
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
_Ended = tuple[dict[str, Any], list[Signal]]  # a sample's `sample_end` data, and all of its signals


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

    A hole is a lost signal. A lost tail, the signals after the last of a stream that arrived,
    cannot be seen from the signals: a sample whose `sample_end` was lost is left out of the log.
    """
    numbers: dict[str, set[int]] = {}
    for signal in signals:
        numbers.setdefault(signal.source, set()).add(int(signal.sequence))
    for source, seen in numbers.items():
        missing = list(itertools.islice((n for n in range(1, max(seen) + 1) if n not in seen), 5))
        if missing:
            raise ValueError(f"signals {missing} never arrived for {source}")


def _in_index_order(signals: list[Signal], name: str) -> list[Any]:
    """A sample's messages of one kind (`message` or `call_message`), each at its index."""
    messages = {data["index"]: data["message"] for data in _named(signals, name)}
    return [messages[index] for index in range(len(messages))]


def final_events(signals: list[Signal]) -> list[Event]:
    """A sample's events as the log holds them, from that sample's signals alone.

    Takes the last attempt: everything after the last attempt that ended with a retry. An event
    is written when it is recorded and again when it completes, so each keeps the place of its
    first signal and the `data` of its last. Then the conversation goes back into the model events.

    Raises if the signals are not one stream, or the stream has a hole.
    """
    sources = {signal.source for signal in signals}
    if len(sources) > 1:
        raise ValueError(f"{signals[0].subject} has signals from {len(sources)} streams: {sorted(sources)}")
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
    (the order written): each has its own sources, so `sequence` cannot order them. A signal given
    twice, the same `id`, counts once.

    Raises if a stream any of the logs is rebuilt from has a hole: one refusal stops all of them.
    """
    by_subject: dict[str, list[Signal]] = {}
    seen: set[str] = set()
    for signal in signals:
        if signal.subject is not None and signal.id not in seen:
            seen.add(signal.id)
            by_subject.setdefault(signal.subject, []).append(signal)
    tasks = [group for subject, group in by_subject.items() if subject.startswith("task/")]
    # Each sample that ended, under the attempt (eval id) that ran it, with its `sample_end` read once.
    ended: dict[str, list[_Ended]] = {}
    for subject, group in by_subject.items():
        if subject.startswith("sample/") and (ends := _named(group, "sample_end")):
            ended.setdefault(ends[0]["eval_id"], []).append((ends[0], group))
    return [_task_log(task, ended) for task in tasks if _named(task, "task_end")]


def log_from_signals(signals: Iterable[Signal]) -> EvalLog:
    """`logs_from_signals` for signals that are about one task."""
    logs = logs_from_signals(signals)
    if len(logs) != 1:
        raise ValueError(f"signals of {len(logs)} tasks that ended; logs_from_signals rebuilds each of them")
    return logs[0]


def _task_log(task: list[Signal], ended: dict[str, list[_Ended]]) -> EvalLog:
    _refuse_holes(task)  # each sample's own stream is checked by `final_events`
    latest: dict[tuple[str | int, int], _Ended] = {}
    # Each attempt at the task has its own eval id, and the task's start signals give their order,
    # so a sample that ended later replaces one with the same id and epoch that ended earlier.
    for start in _named(task, "task_start"):
        for end, sample in ended.get(start["eval_id"], []):
            latest[(end["sample"]["id"], end["sample"]["epoch"])] = (end, sample)

    log = EvalLog.model_validate(_named(task, "task_end")[-1]["log"])
    # The events go in before validation: a sample's timelines name events by uuid, and Inspect
    # resolves those names against the sample's events while it validates.
    log.samples = [
        EvalSample.model_validate({**end["sample"], "events": final_events(sample)}) for end, sample in latest.values()
    ]
    return log
