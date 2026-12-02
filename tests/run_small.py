"""Run the small task once through eval_set(), as its own process, so a test can kill it.

    python -m tests.run_small <log-dir>

One sample at a time, each written to the log as it finishes, on whatever an earlier run left
in the log directory.
"""

from __future__ import annotations

import sys

from inspect_ai import eval_set
from inspect_ai.model import get_model

import metr_signals.inspect._registry  # noqa: F401  registers the hook when the package isn't installed
from tests import tasks


def main() -> None:
    success, _ = eval_set(
        tasks.small_task(),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_small),
        log_dir=sys.argv[1],
        log_format="eval",
        display="none",
        retry_attempts=0,
        max_samples=1,
        log_buffer=1,
    )
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
