"""The scripted task the tests run."""

import os
from pathlib import Path

import anyio
from inspect_ai import Epochs, Task
from inspect_ai import eval as inspect_eval
from inspect_ai.dataset import Sample
from inspect_ai.event import Timeline, TimelineEvent, TimelineSpan
from inspect_ai.log import EvalLog, transcript
from inspect_ai.model import (
    ChatCompletionChoice,
    ChatMessage,
    ChatMessageAssistant,
    ChatMessageUser,
    ContentImage,
    ContentText,
    GenerateConfig,
    ModelOutput,
    get_model,
)
from inspect_ai.scorer import Score, Target, includes, mean, scorer
from inspect_ai.solver import Generate, TaskState, generate, solver, system_message, use_tools
from inspect_ai.tool import ToolCall, ToolChoice, ToolInfo, tool
from inspect_ai.util import sandbox

# Longer than 100 characters, so Inspect stores it as an attachment.
SYSTEM = "You are a careful calculator. Always use the tools you are given rather than doing sums yourself, even when the sum is easy."
PIXEL = (
    "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC"
)


@tool
def add(fail_once: bool):
    has_failed = not fail_once

    async def execute(x: int, y: int) -> int:
        """Add two numbers.

        Args:
            x: first number
            y: second number
        """
        nonlocal has_failed
        await sandbox().exec(["true"])
        if x == 20:
            # Sample k2. Slow its tool call so a test can kill the run during it, and fail its first call.
            await anyio.sleep(float(os.environ.get("TEST_SLOW_SECONDS", "0")))
            if not has_failed:
                has_failed = True
                raise RuntimeError("scripted failure, first call only")
        return x + y

    return execute


@solver
def model_timeline():
    async def solve(state: TaskState, generate: Generate) -> TaskState:
        models = [event for event in transcript().events if event.event == "model"]
        root = TimelineSpan(id="root", name="root", content=[TimelineEvent(event=event) for event in models])
        transcript().add_timeline(Timeline(name="model calls", description="only the model events", root=root))
        return state

    return solve


@scorer(metrics=[mean()])
def not_a_number():
    async def score(state: TaskState, target: Target) -> Score:
        return Score(value=float("nan"), metadata={"infinite": float("inf")})

    return score


def scripted(
    input: list[ChatMessage], tools: list[ToolInfo], tool_choice: ToolChoice, config: GenerateConfig
) -> ModelOutput:
    """Return one `add` call, then the answer. For the "forever" sample, return 40 `add` calls first."""
    results = [message.text for message in input if message.role == "tool"]
    question = next(message.text for message in input if message.role == "user")
    if results and ("forever" not in question or len(results) == 40):
        return ModelOutput.from_content("mockllm/model", f"The answer is {results[0]}")
    x, y = (int(word) for word in question.split() if word.isdigit())
    call = ToolCall(id=f"call_add_{len(input)}", function="add", arguments={"x": x, "y": y})
    message = ChatMessageAssistant(content=f"Adding {x} and {y}.", tool_calls=[call])
    return ModelOutput(model="mockllm/model", choices=[ChatCompletionChoice(message=message, stop_reason="tool_calls")])


def kitchen_task(message_limit: int, fail_once: bool = True) -> Task:
    """Return the scripted task.

    It has a sandbox with a file written at setup, an image in an input, a tool that runs a command
    in the sandbox, a sample that fails once and is retried, a sample that makes 40 tool calls unless
    its message limit stops it, a NaN score, a custom timeline, and two epochs with two reducers.
    """
    question = ChatMessageUser(content=[ContentText(text="add 2 and 3"), ContentImage(image=PIXEL)])
    return Task(
        dataset=[
            Sample(id="k1", input=[question], target="5", files={"notes.txt": "hello"}),
            Sample(id="k2", input="add 20 and 22", target="42"),
            Sample(id="k3", input="add 1 and 1 forever", target="2"),
        ],
        solver=[system_message(SYSTEM), use_tools(add(fail_once)), generate(), model_timeline()],
        scorer=[includes(), not_a_number()],
        epochs=Epochs(2, ["mean", "max"]),
        message_limit=message_limit,
        sandbox="local",
    )


def run_kitchen(log_dir: Path, message_limit: int = 14) -> EvalLog:
    """Run the scripted task once, with images left out of the log: six samples, one of them retried after an error.

    A limit of 14 messages stops sample k3 after six tool calls.
    """
    task, model = kitchen_task(message_limit), get_model("mockllm/model", custom_outputs=scripted)
    [log] = inspect_eval(
        task, model=model, log_dir=str(log_dir), display="none", log_model_api=True, retry_on_error=1, log_images=False
    )
    return log
