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

from metr_signals.fmt import NOT_EVENTS, Producer, SampleEvents, Signal, log_writer

_events = pydantic.TypeAdapter(list[Event])
_messages = pydantic.TypeAdapter(list[ChatMessage])


def signals_from_log(path: str | Path, lane: str | None = "backfill") -> Iterator[Signal]:
    """Every signal a finished log holds: task start, each sample's events and end, task end."""
    header = read_eval_log(str(path), header_only=True)
    spec = header.eval
    producer = Producer(log_writer(spec.eval_id), spec.run_id, spec.eval_set_id, lane)
    yield producer.task_start(spec, header.plan)
    # One sample in memory at a time, in the order the log lists them (the order they finished).
    for summary in read_eval_log_sample_summaries(str(path)):
        sample = read_eval_log_sample(str(path), summary.id, summary.epoch, resolve_attachments=True)
        if sample.uuid is None:
            raise ValueError(f"sample {sample.id} epoch {sample.epoch} has no uuid")
        events = SampleEvents(producer, sample.uuid)
        for event in sample.events:
            yield from events.signals(event)
        yield producer.sample_end(spec.eval_id, sample)
    yield producer.task_end(header)


def write_jsonl(signals: Iterable[Signal], path: str | Path) -> int:
    count = 0
    with open(path, "w") as f:
        for signal in signals:
            f.write(signal.model_dump_json(exclude_none=True) + "\n")
            count += 1
    return count


def read_jsonl(path: str | Path) -> Iterator[Signal]:
    with open(path) as f:
        for line in f:
            yield Signal.model_validate_json(line)


def _in_index_order(signals: list[Signal], name: str) -> list[Any]:
    """The bodies of a sample's `message` or `call_message` signals as a list, by their index."""
    entries = {s.data["index"]: s.data["message"] for s in signals if s.name == name}
    missing = [i for i in range(len(entries)) if i not in entries]
    if missing:
        raise ValueError(f"{name} signals {missing[:5]} never arrived for {signals[0].subject}")
    return [entries[i] for i in range(len(entries))]


def final_events(signals: list[Signal]) -> list[Event]:
    """A sample's events as the log holds them, from that sample's signals alone.

    Takes the last attempt (everything after the last attempt that ended with a retry), keeps
    the latest body sent for each Inspect event, and puts the conversation back into the model
    events. Order is the order each event was first sent, unless the sample's end signal lists
    the order the events have in the log.
    """
    signals = sorted(signals, key=lambda s: s.sequence)
    retried = [i for i, s in enumerate(signals) if s.name == "sample_attempt_end" and s.data["will_retry"]]
    last_attempt = signals[retried[-1] + 1 :] if retried else signals

    latest: dict[str, dict[str, Any]] = {}
    for signal in last_attempt:
        if signal.name not in NOT_EVENTS:
            if signal.originid is None:
                raise ValueError(f"event signal {signal.id} has no originid")
            latest[signal.originid] = signal.data

    end = next((s for s in signals if s.name == "sample_end"), None)
    order = end.data.get("event_uuids") if end else None
    bodies = [latest[u] for u in order if u in latest] if order is not None else list(latest.values())

    # A message's index is its name for the whole sample, whichever attempt first sent it.
    pools = EventsData(
        messages=_messages.validate_python(_in_index_order(signals, "message")),
        calls=_in_index_order(signals, "call_message"),
    )
    return expand_events(_events.validate_python(bodies), pools)


def log_from_signals(signals: Iterable[Signal]) -> EvalLog:
    """Rebuild the log of the one task these signals are about.

    When `eval_set()` retries a task, or a restarted runner picks it up again, Inspect gives the
    new attempt a new eval id, runs only the samples that are not already in the log, and writes
    one log holding the earlier attempt's samples and the new ones. So the log is: the last task
    end, and for every sample id and epoch the last sample that ended, across all of the task's
    attempts.

    A restarted runner is a new source with its own numbering, so `sequence` cannot order one
    attempt against another. The order the signals are given in (the order they arrived) does.
    """
    by_subject: dict[str, list[Signal]] = {}
    for signal in signals:
        by_subject.setdefault(signal.subject, []).append(signal)

    tasks = [subject for subject in by_subject if subject.startswith("task/")]
    if len(tasks) != 1:
        raise ValueError(f"signals of {len(tasks)} tasks; pass one task's signals")
    task_ends = [s for s in by_subject[tasks[0]] if s.name == "task_end"]
    if not task_ends:
        raise ValueError("no task_end signal: the task did not finish, or its end was not published")
    log = EvalLog.model_validate(task_ends[-1].data["log"])

    # Each attempt at the task has its own eval id; the task's start signals give their order.
    starts = [s for s in by_subject[tasks[0]] if s.name == "task_start"]
    attempt_of = {s.data["eval_id"]: n for n, s in enumerate(starts)}

    latest: dict[tuple[str | int, int], tuple[Signal, list[Signal]]] = {}
    for subject, group in by_subject.items():
        end = next((s for s in group if s.name == "sample_end"), None)
        if subject.startswith("sample/") and end is not None and end.data["eval_id"] in attempt_of:
            key = (end.data["sample"]["id"], end.data["sample"]["epoch"])
            if key not in latest or attempt_of[end.data["eval_id"]] > attempt_of[latest[key][0].data["eval_id"]]:
                latest[key] = (end, group)

    samples: list[EvalSample] = []
    for end, group in latest.values():
        # The events go in before validation: a sample's timelines name events by uuid, and
        # Inspect resolves those names against the sample's events while it validates.
        samples.append(EvalSample.model_validate({**end.data["sample"], "events": final_events(group)}))
    log.samples = samples
    return log
