"""A finished log as signals. The eval is scripted: no provider is called and nothing is mocked."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from inspect_ai import Task
from inspect_ai import eval as inspect_eval
from inspect_ai.dataset import Sample
from inspect_ai.model import ChatCompletionChoice, ChatMessageAssistant, ModelOutput, get_model
from inspect_ai.scorer import includes
from inspect_ai.solver import generate, system_message, use_tools
from inspect_ai.tool import ToolCall, tool

from metr_signals.inspect import signals_from_log
from metr_signals.inspect.produce import DATASCHEMA, name_of


@tool
def add():
    async def execute(x: int, y: int) -> int:
        """Add two numbers.

        Args:
            x: first number
            y: second number
        """
        return x + y

    return execute


def scripted(input: list[Any], tools: list[Any], tool_choice: Any, config: Any) -> ModelOutput:
    results = [message.text for message in input if message.role == "tool"]
    if results:
        return ModelOutput.from_content("mockllm/model", f"The answer is {results[0]}")
    call = ToolCall(id="call_add", function="add", arguments={"x": 2, "y": 3})
    message = ChatMessageAssistant(content="I will add them.", tool_calls=[call])
    return ModelOutput(model="mockllm/model", choices=[ChatCompletionChoice(message=message, stop_reason="tool_calls")])


def test_a_log_as_signals_sends_each_message_once(tmp_path: Path) -> None:
    task = Task(
        dataset=[Sample(id="q1", input="add 2 and 3", target="5")],
        solver=[system_message("You add."), use_tools(add()), generate()],
        scorer=includes(),
    )
    [log] = inspect_eval(
        task,
        model=get_model("mockllm/model", custom_outputs=scripted),
        log_dir=str(tmp_path),
        log_format="eval",
        display="none",
    )

    signals = list(signals_from_log(log.location, job="job-1"))

    # Two streams, the task's and the sample's, each numbered from 1 with nothing missing.
    streams: dict[str, list[int]] = {}
    for signal in signals:
        streams.setdefault(signal.source, []).append(int(signal.sequence))
    assert sorted(source.split("/")[-2] for source in streams) == ["sample", "task"]
    assert all(numbers == list(range(1, len(numbers) + 1)) for numbers in streams.values())
    assert {(s.job, s.dataschema, s.source.split("/")[1]) for s in signals} == {("job-1", DATASCHEMA, "log")}
    assert [name_of(s) for s in signals if s.source.split("/")[-2] == "task"] == ["task_start", "task_end"]

    sample = [s for s in signals if s.source.split("/")[-2] == "sample"]
    names = [name_of(s) for s in sample]
    assert names[-1] == "sample_end" and (sample[-1].data or {})["sample"]["events"] == []
    assert names.count("tool") == 1 and names.count("score") == 1

    # The conversation is four messages, each a `message` signal with its index, sent before the
    # first model signal that names it. A model signal carries index ranges, not the messages.
    messages = [s.data or {} for s in sample if name_of(s) == "message"]
    assert [(m["index"], m["message"]["role"]) for m in messages] == [
        (0, "system"),
        (1, "user"),
        (2, "assistant"),
        (3, "tool"),
    ]
    models = [s.data or {} for s in sample if name_of(s) == "model"]
    assert [(m["input"], m["input_refs"]) for m in models] == [([], [[0, 2]]), ([], [[0, 4]])]
    first_model, second_model = (i for i, name in enumerate(names) if name == "model")
    system, user, assistant, tool_result = (i for i, name in enumerate(names) if name == "message")
    assert system < user < first_model < assistant < tool_result < second_model
    # An event's signal carries Inspect's id for the event.
    assert all(s.originid == (s.data or {})["uuid"] for s in sample if name_of(s) in ("model", "tool", "score"))
