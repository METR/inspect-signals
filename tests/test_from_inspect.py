from pathlib import Path

import pydantic
from inspect_ai import Task
from inspect_ai import eval as inspect_eval
from inspect_ai.dataset import Sample
from inspect_ai.event import ModelEvent
from inspect_ai.solver import generate, system_message, user_message

from metr_signals.inspect import signals_from_log
from metr_signals.inspect.produce import Message, name_of


def test_a_log_as_signals_sends_each_message_once(tmp_path: Path) -> None:
    solver = [system_message("You add."), generate(), user_message("And 3 more?"), generate()]
    task = Task(dataset=[Sample(id="q1", input="add 2 and 3")], solver=solver)
    [log] = inspect_eval(task, model="mockllm/model", log_dir=str(tmp_path), log_format="eval", display="none")

    signals = list(signals_from_log(log.location, job="job-1"))

    # The task and the sample each have a stream, numbered from 1.
    sequences_by_stream: dict[str, list[int]] = {}
    for signal in signals:
        sequences_by_stream.setdefault(signal.source.split("/")[-2], []).append(int(signal.sequence))
    assert sorted(sequences_by_stream) == ["sample", "task"]
    assert all(numbers == list(range(1, len(numbers) + 1)) for numbers in sequences_by_stream.values())
    assert {signal.job for signal in signals} == {"job-1"}
    # Two model calls share a conversation of four messages. Each message is one signal, and each
    # model signal refers to its messages by index range.
    as_message = pydantic.TypeAdapter(Message).validate_python
    messages = [as_message(signal.data) for signal in signals if name_of(signal) == "message"]
    assert [(m.index, m.message.role) for m in messages] == [(0, "system"), (1, "user"), (2, "assistant"), (3, "user")]
    models = [ModelEvent.model_validate(signal.data) for signal in signals if name_of(signal) == "model"]
    assert [(m.input, m.input_refs) for m in models] == [([], [(0, 2)]), ([], [(0, 4)])]
