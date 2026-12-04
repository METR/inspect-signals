"""Test only: small tasks that make the signals hook do more than Hawk's `e2e_hello` does."""

from __future__ import annotations

from inspect_ai import Task, task
from inspect_ai.agent import react
from inspect_ai.dataset import Sample
from inspect_ai.scorer import includes
from inspect_ai.solver import Generate, Solver, TaskState, solver
from inspect_ai.tool import bash
from inspect_swe import claude_code

# Sample ids that have raised once in this process. A retry by Inspect, of the sample or of the
# task, happens in the same runner process, so the second attempt goes through.
_FAILED_ONCE: set[str] = set()


@solver
def fail_once(sample_id: str) -> Solver:
    async def solve(state: TaskState, generate: Generate) -> TaskState:
        if str(state.sample_id) == sample_id and sample_id not in _FAILED_ONCE:
            _FAILED_ONCE.add(sample_id)
            raise RuntimeError("signals-e2e: this sample fails on its first attempt")
        return state

    return solve


@task
def sandbox_tools(sample_count: int = 8, fail_first: bool = False) -> Task:
    """Each sample has a model run two shell commands in its sandbox, one per turn, and report the result."""
    agent = react(
        prompt="Use the bash tool for every command you are asked to run. Run one command per turn.",
        tools=[bash(timeout=60)],
    )
    return Task(
        dataset=[
            Sample(
                id=f"file-{i + 1}",
                input=(
                    f"First run `echo signals-{i + 1} > /tmp/out.txt`. Then, in a second turn, run "
                    "`cat /tmp/out.txt`. Then submit exactly what the second command printed."
                ),
                target=f"signals-{i + 1}",
            )
            for i in range(sample_count)
        ],
        solver=[fail_once("file-2"), agent] if fail_first else agent,
        scorer=includes(),
        sandbox="docker",
        message_limit=20,
    )


@task
def claude_code_shell(sample_count: int = 2) -> Task:
    """Claude Code, through Inspect's sandbox bridge, runs a shell command and reports part of its output."""
    return Task(
        dataset=[
            Sample(
                id=f"hash-{i + 1}",
                input=(
                    f"Create a file /tmp/note-{i + 1}.txt containing exactly the text 'signals' (no newline), compute "
                    "its SHA-256 with a shell command, and reply with the first 8 hex characters of the hash."
                ),
                target="c1d2c1df",
            )
            for i in range(sample_count)
        ],
        solver=claude_code(),
        scorer=includes(),
        sandbox="docker",
    )
