"""Check a finished log sample by sample: Inspect -> signals -> Inspect, with nothing lost.

For running over many real logs. One sample is in memory at a time, and nothing is written
except the result. Every signal goes through its JSON form on the way, as it would on the
Signal Stream. The result holds counts and field paths only, never values from the log.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Any

from inspect_ai.log import EvalLog, EvalSample, read_eval_log, read_eval_log_sample, read_eval_log_sample_summaries

from metr_signals.inspect.compare import differences
from metr_signals.inspect.convert import final_events
from metr_signals.inspect.produce import InspectSignals, SampleEvents, jsonable_python, log_producer, name_of
from metr_signals.signal import Signal, decode_data

# What a sample that cannot be converted or rebuilt raises: bad or unexpected data in the log
# (pydantic's ValidationError is a ValueError), or a field this code assumed and didn't find.
CONVERSION_ERRORS = (ValueError, KeyError, TypeError, IndexError, AttributeError)


def through_json(signal: Signal) -> Signal:
    """The signal as a consumer of a file or the Signal Stream gets it.

    `to_json` refuses anything that is not strict JSON.
    """
    return Signal.from_json(signal.to_json())


def _paths(a: Any, b: Any) -> Counter[str]:
    return Counter(path for path, _, _ in differences(a, b))


def check_log(path: str | Path) -> dict[str, Any]:
    header = read_eval_log(str(path), header_only=True)
    spec = header.eval
    of_this_log = InspectSignals(log_producer(spec.eval_id), spec.run_id, spec.eval_set_id)
    result: dict[str, Any] = {
        "file": Path(path).name,
        "written_by_inspect": (spec.packages or {}).get("inspect_ai"),
        "status": header.status,
        "samples": 0,
        "samples_without_uuid": 0,
        "samples_that_differ": 0,
        "samples_that_failed": 0,
        "signals": 0,
        "signal_bytes": 0,
        "largest_signal_bytes": 0,
        "signals_by_type": Counter(),
        "differing_paths": Counter(),
        "errors": Counter(),
        "sample_fields_seen": Counter(),
    }

    def count(signal: Signal) -> Signal:
        size = len(signal.to_json())
        result["signals"] += 1
        result["signal_bytes"] += size
        result["largest_signal_bytes"] = max(result["largest_signal_bytes"], size)
        result["signals_by_type"][name_of(signal)] += 1
        return through_json(signal)

    count(of_this_log.task_start(spec, header.plan))
    end = count(of_this_log.task_end(header))
    original_header = jsonable_python(header.model_copy(update={"location": "", "etag": None}))
    rebuilt_header = jsonable_python(
        EvalLog.model_validate(decode_data(end.data)["log"]).model_copy(update={"location": ""})
    )
    result["header_differing_paths"] = dict(_paths(original_header, rebuilt_header))

    for summary in read_eval_log_sample_summaries(str(path)):
        result["samples"] += 1
        try:
            sample = read_eval_log_sample(str(path), summary.id, summary.epoch, resolve_attachments=True)
            if sample.uuid is None:
                result["samples_without_uuid"] += 1
                continue
            events = SampleEvents(of_this_log, sample.uuid)
            signals = [count(s) for event in sample.events for s in events.signals(event)]
            signals.append(count(of_this_log.sample_end(spec.eval_id, sample)))
            end_data = decode_data(signals[-1].data)
            rebuilt = EvalSample.model_validate({**end_data["sample"], "events": final_events(signals)})
            original = jsonable_python(sample)
            result["sample_fields_seen"].update(k for k, v in original.items() if v not in (None, [], {}))
            paths = _paths(original, jsonable_python(rebuilt))
        except CONVERSION_ERRORS as error:
            result["samples_that_failed"] += 1
            result["errors"][f"{type(error).__name__}: {str(error).splitlines()[0][:120]}"] += 1
            continue
        if paths:
            result["samples_that_differ"] += 1
            result["differing_paths"].update(paths)

    for key in ("signals_by_type", "differing_paths", "errors", "sample_fields_seen"):
        result[key] = dict(result[key])
    return result
