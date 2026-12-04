import datetime
import json
import math

import pydantic
import pytest
from pydantic import JsonValue

from metr_signals import Producer, Signal, decode_data

NOW = datetime.datetime(2026, 12, 3, 18, 4, 11, tzinfo=datetime.UTC)


def test_a_signal_reads_back_as_it_was_written() -> None:
    data: dict[str, JsonValue] = {"score": math.nan, "bounds": [math.inf, -math.inf], "text": "half a pair: \ud83d ✓"}
    signal = Producer("/inspect/run").signal("org.metr.inspect.score.v1", "sample/a", NOW, data, originid="event-1")
    line = signal.to_json()
    assert line.isascii() and '"time":"2026-12-03T18:04:11Z"' in line
    back = Signal.from_json(line)
    assert back == signal
    decoded = decode_data(back.data or {})
    score = decoded.pop("score")
    assert isinstance(score, float) and math.isnan(score)
    assert decoded == {key: value for key, value in data.items() if key != "score"}

    # A CloudEvents extension attribute is kept. A line without a required attribute is refused.
    attributes = json.loads(line)
    assert json.loads(Signal.from_json(json.dumps({**attributes, "traceparent": "00-ab"})).to_json()) == {
        **attributes,
        "traceparent": "00-ab",
    }
    del attributes["specversion"]
    with pytest.raises(pydantic.ValidationError):
        Signal.from_json(json.dumps(attributes))


def test_each_stream_is_numbered_from_one() -> None:
    producer = Producer("/runner/job-1/run-1", job="job-1")
    a1, b1, a2 = (producer.signal("org.metr.test.run.v1", s, NOW, {}) for s in ("sample/a", "sample/b", "sample/a"))

    assert (a1.source, a1.sequence) == ("/runner/job-1/run-1/sample/a", "0000000001")
    assert (b1.sequence, a2.sequence) == ("0000000001", "0000000002")
    assert (a1.job, a1.compartment) == ("job-1", "default")
