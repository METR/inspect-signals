"""Run the small task through eval_set() as a process of its own, for `just demo` and for a test to kill.

    METR_SIGNALS_TO=<directory> python -m tests.run_small <log-dir>

One sample at a time, on top of whatever an earlier run left in the log directory. Then it says
whether a log rebuilt from the directory's signals is the log Inspect wrote, and exits 1 if not.
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

from inspect_ai import eval_set
from inspect_ai.log import write_eval_log
from inspect_ai.model import get_model

from metr_signals import read_signals
from metr_signals.inspect import log_from_signals
from metr_signals.inspect.compare import compare_meaning
from tests import tasks


def main() -> None:
    success, logs = eval_set(
        tasks.small_task(),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted_small),
        log_dir=sys.argv[1],
        log_format="eval",
        display="none",
        retry_attempts=0,
        max_samples=1,
        log_buffer=1,
    )
    if not success:
        sys.exit("the eval set did not succeed")
    with tempfile.TemporaryDirectory() as scratch:
        rebuilt = Path(scratch, "rebuilt.eval")
        write_eval_log(log_from_signals(read_signals(os.environ["METR_SIGNALS_TO"])), str(rebuilt))
        differing = compare_meaning(Path(logs[0].location), rebuilt)
    print(f"A log rebuilt from the signals alone differs from Inspect's in {len(differing)} places: {list(differing)}")
    sys.exit(1 if differing else 0)


if __name__ == "__main__":
    main()
