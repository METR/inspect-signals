"""A finished log as signals. The eval is scripted: no provider is called and nothing is mocked."""

from pathlib import Path

from inspect_ai import Task
from inspect_ai import eval as inspect_eval
from inspect_ai.dataset import Sample
from inspect_ai.solver import generate, system_message, user_message

from metr_signals.inspect import signals_from_log
from metr_signals.inspect.produce import name_of


def test_a_log_as_signals_sends_each_message_once(tmp_path: Path) -> None:
    solver = [system_message("You add."), generate(), user_message("And 3 more?"), generate()]
    task = Task(dataset=[Sample(id="q1", input="add 2 and 3")], solver=solver)
    [log] = inspect_eval(task, model="mockllm/model", log_dir=str(tmp_path), log_format="eval", display="none")

    signals = list(signals_from_log(log.location, job="job-1"))

    # Two streams, the task's and the sample's, each numbered from 1 with nothing missing.
    streams: dict[str, list[int]] = {}
    for signal in signals:
        streams.setdefault(signal.source.split("/")[-2], []).append(int(signal.sequence))
    assert sorted(streams) == ["sample", "task"]
    assert all(numbers == list(range(1, len(numbers) + 1)) for numbers in streams.values())
    assert {signal.job for signal in signals} == {"job-1"}
    # Two model calls over a conversation of four messages: each message is one signal with its
    # index, and a model signal carries index ranges, not the messages.
    messages = [signal.data or {} for signal in signals if name_of(signal) == "message"]
    assert [(m["index"], m["message"]["role"]) for m in messages] == [
        (0, "system"),
        (1, "user"),
        (2, "assistant"),
        (3, "user"),
    ]
    models = [signal.data or {} for signal in signals if name_of(signal) == "model"]
    assert [(m["input"], m["input_refs"]) for m in models] == [([], [[0, 2]]), ([], [[0, 4]])]
