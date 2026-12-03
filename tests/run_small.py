"""Run a small task once through eval_set(), as its own process, so a test can kill it.

    python -m tests.run_small <log-dir> [checkpoints]

One sample at a time, each written to the log as it finishes, on whatever an earlier run left
in the log directory. With `checkpoints`, the task is a ReAct agent that takes a checkpoint
after every turn, so a second run resumes an unfinished sample from its last checkpoint.
"""

from __future__ import annotations

import os
import sys

import inspect_ai._util._async as inspect_async
from inspect_ai import eval_set
from inspect_ai.model import get_model
from inspect_ai.util import CheckpointConfig, TurnInterval

import metr_signals.inspect._registry  # noqa: F401  registers the hook when the package isn't installed
from metr_signals.inspect.hook import SignalHooks
from tests import tasks


def main() -> None:
    if "TEST_SHUTDOWN_SECONDS" in os.environ:
        # For a test that stops a run whose signals cannot be written, and should not take 30 seconds.
        SignalHooks.shutdown_seconds = float(os.environ["TEST_SHUTDOWN_SECONDS"])
    checkpoints = sys.argv[2:] == ["checkpoints"]
    success, _ = eval_set(
        tasks.agent_task() if checkpoints else tasks.small_task(),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_agent if checkpoints else tasks.scripted_small),
        log_dir=sys.argv[1],
        log_format="eval",
        display="none",
        retry_attempts=0,
        max_samples=1,
        log_buffer=1,
        log_model_api=checkpoints,
        checkpoint=CheckpointConfig(trigger=TurnInterval(every=1), retention="retain") if checkpoints else None,
    )
    if inspect_async._initialised_nest_asyncio:
        # The hook made Inspect read a log inside its event loop (see the fixture in test_signals.py).
        sys.exit("Inspect re-entered its event loop")
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
