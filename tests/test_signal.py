import datetime
import json
import math
import subprocess
import sys

from metr_signals import Producer, Signal, decode_data

NOW = datetime.datetime(2026, 12, 3, 18, 4, 11, tzinfo=datetime.UTC)


def not_strict_json(constant: str) -> float:
    raise AssertionError(f"{constant} is not strict JSON")


def test_a_signal_reads_back_as_it_was_written() -> None:
    data = {"score": math.nan, "bounds": [math.inf, -math.inf], "text": "half a pair: \ud83d", "note": "naïve ✓"}
    signal = Producer("/inspect/run").signal("org.metr.inspect.score.v1", "sample/a", NOW, data, originid="event-1")

    line = signal.to_json()

    # UTF-8 can hold the line (half a surrogate pair cannot be encoded), and it has no bare NaN.
    json.loads(line.encode(), parse_constant=not_strict_json)
    back = Signal.from_json(line)
    assert back == signal
    decoded = decode_data(back.data)
    assert math.isnan(decoded.pop("score"))
    assert decoded == {key: value for key, value in data.items() if key != "score"}


def test_each_stream_is_numbered_from_one() -> None:
    producer = Producer("/runner/job-1/run-1", job="job-1")

    a1, b1, a2 = (
        producer.signal("org.metr.test.v1", stream, NOW, {}) for stream in ("sample/a", "sample/b", "sample/a")
    )

    assert (a1.source, a1.sequence) == ("/runner/job-1/run-1/sample/a", "0000000001")
    assert (b1.source, b1.sequence) == ("/runner/job-1/run-1/sample/b", "0000000001")
    assert (a2.source, a2.sequence) == (a1.source, "0000000002")
    assert (a1.job, a1.compartment, a1.time) == ("job-1", "default", NOW.isoformat())
    # An id follows from its stream and number, so the same signal sent twice is one signal.
    assert len({a1.id, b1.id, a2.id}) == 3
    assert Producer("/runner/job-1/run-1").signal("org.metr.test.v1", "sample/a", NOW, {}).id == a1.id


def test_importing_the_package_does_not_import_inspect() -> None:
    code = "import sys, metr_signals; sys.exit('inspect_ai' in sys.modules)"
    subprocess.run([sys.executable, "-c", code], check=True)
