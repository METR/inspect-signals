"""Run the kitchen-sink task through `eval_set()` with the hook on, then rebuild its log from the signals.

    METR_SIGNALS_TO=<directory> python -m tests.run_eval_set <log-dir>

`just demo` runs it. A test kills it and runs it again on the same log directory. It exits 1
unless the rebuilt log equals the log Inspect wrote.
"""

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

if __name__ == "__main__":
    task, model = tasks.kitchen_task(message_limit=14), get_model("mockllm/model", custom_outputs=tasks.scripted)
    tasks.FAIL_ONCE_FOR.clear()
    success, logs = eval_set(task, model=model, log_dir=sys.argv[1], display="none", max_samples=1, log_buffer=1)
    with tempfile.TemporaryDirectory() as scratch:
        write_eval_log(log_from_signals(read_signals(os.environ["METR_SIGNALS_TO"])), f"{scratch}/rebuilt.eval")
        differing = compare_meaning(Path(logs[0].location), Path(scratch, "rebuilt.eval"))
    print(f"The log rebuilt from the signals differs from Inspect's log in {len(differing)} paths: {list(differing)}")
    sys.exit(0 if success and not differing else 1)
