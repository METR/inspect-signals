import datetime
import json
import math

import pytest
from pydantic import JsonValue, ValidationError

from metr_signals import Producer, Signal

NOW = datetime.datetime(2026, 12, 3, 18, 4, 11, tzinfo=datetime.UTC)


def test_a_signal_reads_back_as_it_was_written() -> None:
    data: dict[str, JsonValue] = {"score": math.nan, "bounds": [math.inf, -math.inf], "text": "half a pair: \ud83d ✓"}
    signal = Producer("/inspect/run").signal("org.metr.inspect.score.v1", "sample/a", NOW, data, originid="event-1")
    line = signal.to_json()
    assert line.isascii() and '"time":"2026-12-03T18:04:11Z"' in line and '"score":{"$numberDouble":"NaN"}' in line
    # The signals compare equal although NaN is unequal to itself, because both hold the one `math.nan` object.
    assert Signal.from_json(line) == signal

    # A CloudEvents extension attribute is kept.
    extended = {**json.loads(line), "traceparent": "00-ab"}
    assert json.loads(Signal.from_json(json.dumps(extended)).to_json()) == extended


def test_each_stream_is_numbered_from_one() -> None:
    producer = Producer("/runner/job-1/run-1", job="job-1")
    for event_type, time in (("invalid", NOW), ("org.metr.test.run.v1", NOW.replace(tzinfo=None))):
        with pytest.raises(ValidationError):
            producer.signal(event_type, "sample/a", time, {})
    a1, b1, a2 = (producer.signal("org.metr.test.run.v1", s, NOW, {}) for s in ("sample/a", "sample/b", "sample/a"))

    assert (a1.source, a1.sequence) == ("/runner/job-1/run-1/sample/a", "0000000001")
    assert (b1.sequence, a2.sequence) == ("0000000001", "0000000002")
    assert (a1.job, a1.compartment) == ("job-1", "default")


def test_json_boundary_rejects_lossy_keys_and_nonstandard_numbers() -> None:
    signal = Producer("/test").signal("org.metr.test.run.v1", "s", NOW, {})
    assert Signal.from_json(signal.model_copy(update={"data": {"t": (math.inf,)}}).to_json()).data == {"t": [math.inf]}
    with pytest.raises(TypeError, match="keys must be strings"):
        signal.model_copy(update={"data": {"n": {1: "integer", "1": "string"}}}).to_json()
    line = signal.model_copy(update={"data": {"n": 1.5}}).to_json()
    for token in ("NaN", "Infinity", "-Infinity", "1e400"):
        with pytest.raises(ValidationError, match="finite"):
            Signal.from_json(line.replace("1.5", token))
