"""Test only: small tasks that make the signals hook do more than Hawk's `e2e_hello` does."""

from __future__ import annotations

from inspect_ai import Task, task
from inspect_ai.agent import react
from inspect_ai.dataset import Sample
from inspect_ai.scorer import includes
from inspect_ai.solver import Generate, Solver, TaskState, solver
from inspect_ai.tool import bash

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
