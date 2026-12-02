"""A scripted task that does what real tasks do, for the live tests. No provider is called."""

from __future__ import annotations

import base64
import os
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import anyio
import sniffio
from inspect_ai import Epochs, Task
from inspect_ai.agent import react
from inspect_ai.dataset import Sample
from inspect_ai.event import Timeline, TimelineEvent, TimelineSpan
from inspect_ai.log import transcript
from inspect_ai.model import (
    ChatCompletionChoice,
    ChatMessageAssistant,
    ChatMessageUser,
    ContentImage,
    ContentText,
    ModelOutput,
)
from inspect_ai.scorer import Score, Target, includes, match, mean, scorer
from inspect_ai.scorer import score as score_now
from inspect_ai.solver import TaskState, generate, solver, system_message, use_tools
from inspect_ai.tool import ToolCall, tool
from inspect_ai.util import StoreModel, sandbox, store_as
from pydantic import Field

SYSTEM = "You are a careful calculator. " + "Always use the tools you are given rather than doing sums yourself. " * 3
FAIL_ONCE_FOR: set[tuple[int, int]] = set()
# A test puts a function here to have something happen in the middle of a sample, inside a tool call.
WHEN_ADD_IS_CALLED: list[Callable[[], None]] = []
# When the scripted model of the small task was called (time.monotonic()).
MODEL_CALLS: list[float] = []


class Progress(StoreModel):
    checks: list[str] = Field(default_factory=list)


@tool
def add():
    async def execute(x: int, y: int) -> int:
        """Add two numbers.

        Args:
            x: first number
            y: second number
        """
        if (x, y) in FAIL_ONCE_FOR:
            FAIL_ONCE_FOR.discard((x, y))
            raise RuntimeError("scripted failure, first attempt only")
        while WHEN_ADD_IS_CALLED:
            WHEN_ADD_IS_CALLED.pop()()
        return x + y

    return execute


@tool
def check_progress(state: TaskState):
    async def execute() -> str:
        """Score the work so far."""
        # Scoring in the middle of a sample, the way METR's task bridge does it (mtb/tools.py).
        scores = await score_now(state)
        store_as(Progress).checks.append(str(scores[0].value))
        return f"current score: {scores[0].value}"

    return execute


@tool
def shell_echo():
    async def execute(text: str) -> str:
        """Echo text in the sandbox.

        Args:
            text: what to echo
        """
        result = await sandbox().exec(["echo", text])
        return result.stdout.strip()

    return execute


@solver
def add_tools():
    async def solve(state: TaskState, generate: Any) -> TaskState:
        state.tools.extend([add(), check_progress(state), shell_echo()])
        state.metadata["set_by_solver"] = {"nested": [1, 2, 3]}
        return state

    return solve


@solver
def add_timeline(name: str, kind: str):
    async def solve(state: TaskState, generate: Any) -> TaskState:
        chosen = [e for e in transcript().events if e.event == kind]
        root = TimelineSpan(id="root", name="root", content=[TimelineEvent(event=e) for e in chosen])
        transcript().add_timeline(Timeline(name=name, description=f"only the {kind} events", root=root))
        return state

    return solve


@scorer(metrics=[mean()])
def not_a_number():
    async def score(state: TaskState, target: Target) -> Score:
        return Score(value=float("nan"), explanation="no score", metadata={"infinite": float("inf")})

    return score


def scripted(input: list[Any], tools: list[Any], tool_choice: Any, config: Any) -> ModelOutput:
    results = [m.text for m in input if m.role == "tool"]
    question = next(m.text for m in input if m.role == "user")
    x, y = (int(n) for n in question.split() if n.isdigit())
    turn = len(input)
    if "forever" in question:
        calls = [ToolCall(id=f"call_add_{turn}", function="add", arguments={"x": x, "y": y})]
    elif not results:
        calls = [
            ToolCall(id=f"call_add_{turn}", function="add", arguments={"x": x, "y": y}),
            ToolCall(id=f"call_echo_{turn}", function="shell_echo", arguments={"text": "hello from the sandbox"}),
        ]
    elif len(results) == 2:
        calls = [ToolCall(id=f"call_check_{turn}", function="check_progress", arguments={})]
    else:
        return ModelOutput.from_content("mockllm/model", f"The answer is {results[0]}")
    message = ChatMessageAssistant(content=f"So far I think the answer is {x + y}.", tool_calls=calls)
    return ModelOutput(model="mockllm/model", choices=[ChatCompletionChoice(message=message, stop_reason="tool_calls")])


def kitchen_task(message_limit: int) -> Task:
    """Mid-sample scoring, a typed store, a sandbox with files written during setup, a message
    limit one sample hits, three scorers (one returns NaN), two epochs with two reducers,
    metadata changed by a solver, custom timelines, and a sample that fails once and is retried."""
    FAIL_ONCE_FOR.add((20, 22))
    return Task(
        dataset=[
            Sample(
                id="k1", input="add 2 and 3", target="5", files={"notes.txt": "hello"}, metadata={"note": "n" * 300}
            ),
            Sample(id="k2", input="add 20 and 22", target="42"),
            Sample(id="k3", input="add 1 and 1 forever", target="2"),
        ],
        solver=[
            system_message(SYSTEM),
            add_tools(),
            add_timeline("setup", "state"),
            generate(),
            add_timeline("model calls", "model"),
        ],
        scorer=[includes(), match(), not_a_number()],
        epochs=Epochs(2, ["mean", "max"]),
        message_limit=message_limit,
        sandbox="local",
    )


@tool
def slow_double():
    async def execute(x: int) -> int:
        """Double a number.

        Args:
            x: the number
        """
        if x == 20 or "TEST_SLOW_EVERY_SAMPLE" in os.environ:
            # Sample q2 only unless told otherwise, so a test can kill the run while q2's tool
            # call is in progress and q1 has already ended.
            await anyio.sleep(float(os.environ.get("TEST_SLOW_SECONDS", "0")))
        return 2 * x

    return execute


def scripted_small(input: list[Any], tools: list[Any], tool_choice: Any, config: Any) -> ModelOutput:
    note("model-called")
    MODEL_CALLS.append(time.monotonic())
    results = [m.text for m in input if m.role == "tool"]
    if len(results) >= 2:
        return ModelOutput.from_content(
            "mockllm/model", f"The answer is {results[0]} (and doubled first: {results[1]})"
        )
    question = next(m.text for m in input if m.role == "user")
    x, y = (int(n) for n in question.split() if n.isdigit())
    message = ChatMessageAssistant(
        content="I will add them and double the first.",
        tool_calls=[
            ToolCall(id="call_add", function="add", arguments={"x": x, "y": y}),
            ToolCall(id="call_double", function="slow_double", arguments={"x": x}),
        ],
    )
    return ModelOutput(model="mockllm/model", choices=[ChatCompletionChoice(message=message, stop_reason="tool_calls")])


def note(name: str) -> None:
    """Leave a mark that a test in another process can look for, if it asked for them with TEST_NOTES."""
    folder = os.environ.get("TEST_NOTES")
    if folder:
        Path(folder).mkdir(parents=True, exist_ok=True)
        Path(folder, name).touch()


@solver
def note_async_backend():
    async def solve(state: TaskState, generate: Any) -> TaskState:
        state.metadata["async_backend"] = sniffio.current_async_library()
        note("solver-ran")
        return state

    return solve


def small_task(name: str = "small") -> Task:
    """Two samples, two tool calls each. `add` can fail q2 once; `slow_double` can hold q2 up."""
    return Task(
        name=name,
        dataset=[
            Sample(id="q1", input="add 2 and 3", target="5"),
            Sample(id="q2", input="add 20 and 22", target="42"),
        ],
        solver=[system_message(SYSTEM), note_async_backend(), use_tools(add(), slow_double()), generate()],
        scorer=includes(),
    )


IMAGE = "data:image/png;base64," + base64.b64encode(b"\x89PNG\r\n\x1a\n" + b"pixels" * 40).decode()


@tool
def read_note():
    async def execute(name: str) -> str:
        """Read a note.

        Args:
            name: which note
        """
        # Half of a surrogate pair is text that cannot be UTF-8. A tool can return it.
        return "half an emoji: \ud83d" if name == "torn" else "plain text"

    return execute


def scripted_odd(input: list[Any], tools: list[Any], tool_choice: Any, config: Any) -> ModelOutput:
    if any(m.role == "tool" for m in input):
        return ModelOutput.from_content("mockllm/model", "done: 5")
    question = next(m.text for m in input if m.role == "user")
    name = "torn" if "torn" in question else "whole"
    message = ChatMessageAssistant(
        content="reading", tool_calls=[ToolCall(id="call_note", function="read_note", arguments={"name": name})]
    )
    return ModelOutput(model="mockllm/model", choices=[ChatCompletionChoice(message=message, stop_reason="tool_calls")])


def odd_task() -> Task:
    """Samples that go the ways a real run can: a sandbox whose setup script fails (Inspect then
    calls no attempt hooks for the sample), an image in the input, and a tool result that is not
    valid Unicode."""
    with_image = [ContentText(text="read the whole note"), ContentImage(image=IMAGE)]
    return Task(
        dataset=[
            Sample(id="plain", input="read the whole note", target="5"),
            Sample(id="setup-fails", input="read the whole note", target="5", setup="echo broken >&2; exit 1"),
            Sample(id="image", input=[ChatMessageUser(content=with_image)], target="5"),
            Sample(id="torn-text", input="read the torn note", target="5"),
        ],
        solver=[use_tools(read_note()), generate()],
        scorer=includes(),
        sandbox="local",
    )


Q2_TURNS = 4
# A test puts a turn number here to make q2's tool call fail at that turn, once.
FAIL_Q2_ONCE_AT_TURN: list[int] = []


@tool
def counted_add():
    q2_calls = 0

    async def execute(x: int, y: int) -> int:
        """Add two numbers.

        Args:
            x: first number
            y: second number
        """
        nonlocal q2_calls
        if x == 20:
            q2_calls += 1
            if q2_calls == int(os.environ.get("TEST_HANG_AT_TURN", "0")):
                # Sample q2 only, so a test can kill the run at a turn of its choosing.
                await anyio.sleep(600)
            if FAIL_Q2_ONCE_AT_TURN == [q2_calls]:
                FAIL_Q2_ONCE_AT_TURN.clear()
                raise RuntimeError("scripted failure, once")
        return x + y

    return execute


def scripted_agent(input: list[Any], tools: list[Any], tool_choice: Any, config: Any) -> ModelOutput:
    results = [m.text for m in input if m.role == "tool"]
    question = next(m.text for m in input if m.role == "user")
    x, y = (int(n) for n in question.split() if n.isdigit())
    if len(results) >= (Q2_TURNS if x == 20 else 1):
        call = ToolCall(id=f"submit_{len(results)}", function="submit", arguments={"answer": f"The answer is {x + y}"})
    else:
        call = ToolCall(id=f"add_{len(results)}", function="counted_add", arguments={"x": x, "y": y})
    message = ChatMessageAssistant(content=f"Step {len(results) + 1}.", tool_calls=[call])
    return ModelOutput(model="mockllm/model", choices=[ChatCompletionChoice(message=message, stop_reason="tool_calls")])


def agent_task() -> Task:
    """A ReAct agent, whose loop is what takes checkpoints: q1 takes one turn and q2 takes four."""
    return Task(
        dataset=[
            Sample(id="q1", input="add 2 and 3", target="5"),
            Sample(id="q2", input="add 20 and 22", target="42"),
        ],
        solver=react(tools=[counted_add()]),
        scorer=includes(),
    )
