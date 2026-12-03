import datetime
import json
import math

from metr_signals import Producer, Signal, decode_data

NOW = datetime.datetime(2026, 12, 3, 18, 4, 11, tzinfo=datetime.UTC)


def test_a_signal_reads_back_as_it_was_written() -> None:
    data = {"score": math.nan, "bounds": [math.inf, -math.inf], "text": "half a pair: \ud83d"}
    signal = Producer("/inspect/run").signal("org.metr.inspect.score.v1", "sample/a", NOW, data, originid="event-1")
    line = signal.to_json()
    json.loads(line.encode())  # UTF-8 can hold the line, though not half a surrogate pair as it is
    back = Signal.from_json(line)
    assert back == signal
    decoded = decode_data(back.data)
    assert math.isnan(decoded.pop("score")) and decoded == {k: v for k, v in data.items() if k != "score"}


def test_each_stream_is_numbered_from_one() -> None:
    producer = Producer("/runner/job-1/run-1", job="job-1")
    a1, b1, a2 = (producer.signal("org.metr.test.v1", s, NOW, {}) for s in ("sample/a", "sample/b", "sample/a"))

    assert (a1.source, a1.sequence) == ("/runner/job-1/run-1/sample/a", "0000000001")
    assert (b1.sequence, a2.sequence) == ("0000000001", "0000000002")
    assert (a1.job, a1.compartment) == ("job-1", "default")
