"""Run a small task once through eval_set(), as its own process, so a test can kill it.

    python -m tests.run_small <log-dir> [checkpoints]

One sample at a time, each written to the log as it finishes, on whatever an earlier run left
in the log directory. With `checkpoints`, the task is a ReAct agent that takes a checkpoint
after every turn, so a second run resumes an unfinished sample from its last checkpoint.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Sequence

import inspect_ai._util._async as inspect_async
from inspect_ai import eval_set
from inspect_ai.model import get_model
from inspect_ai.util import CheckpointConfig, TurnInterval

import metr_signals.inspect._registry  # noqa: F401  registers the hook when the package isn't installed
from metr_signals import BatchProcessor, Failure, Processor, Signal
from metr_signals.inspect import hook
from metr_signals.inspect.hook import SignalHooks
from tests import tasks


class Broken:
    """An exporter that breaks its contract: it raises where it may only return failures."""

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        raise RuntimeError("an exporter returns failures, it does not raise")

    def shutdown(self) -> None:
        pass


def main() -> None:
    # For the tests that stop a held run, which should not take the 30 and 60 seconds a real one does.
    if "TEST_SHUTDOWN_SECONDS" in os.environ:
        SignalHooks.shutdown_seconds = float(os.environ["TEST_SHUTDOWN_SECONDS"])
    if "TEST_HOLD_LOG_SECONDS" in os.environ:
        SignalHooks.hold_log_seconds = float(os.environ["TEST_HOLD_LOG_SECONDS"])
    opened: list[Processor] = []
    open_for_address = hook.open_processor

    def open_processor(address: str) -> Processor:
        processor = BatchProcessor(Broken()) if "TEST_EXPORTER_RAISES" in os.environ else open_for_address(address)
        if "TEST_TOLERANCE_SECONDS" in os.environ and isinstance(processor, BatchProcessor):
            # How long a signal may go unwritten before samples are held: five seconds unless a test says.
            processor.tolerance = float(os.environ["TEST_TOLERANCE_SECONDS"])
        opened.append(processor)
        return processor

    hook.open_processor = open_processor
    checkpoints = sys.argv[2:] == ["checkpoints"]
    try:
        success, _ = eval_set(
            tasks.agent_task() if checkpoints else tasks.small_task(),
            model=get_model(
                "mockllm/model", custom_outputs=tasks.scripted_agent if checkpoints else tasks.scripted_small
            ),
            log_dir=sys.argv[1],
            log_format="eval",
            display="none",
            retry_attempts=0,
            max_samples=1,
            log_buffer=1,
            log_model_api=checkpoints,
            checkpoint=CheckpointConfig(trigger=TurnInterval(every=1), retention="retain") if checkpoints else None,
        )
    finally:
        # However the run ended, for the test that stops one: the state it left each processor in.
        states = [type(processor.state).__name__ for processor in opened if isinstance(processor, BatchProcessor)]
        print(f"processors when the run returned: {states}", flush=True)
    if inspect_async._initialised_nest_asyncio:
        # The hook made Inspect read a log inside its event loop (see the fixture in test_signals.py).
        sys.exit("Inspect re-entered its event loop")
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
