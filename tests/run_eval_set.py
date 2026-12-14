"""Run the scripted task through `eval_set()` on the log directory given. A test kills this and runs it again."""

import sys

from inspect_ai import eval_set
from inspect_ai.model import get_model

from tests import tasks

if __name__ == "__main__":
    model = get_model("mockllm/model", custom_outputs=tasks.scripted)
    task = tasks.scripted_task(14)
    eval_set(task, model=model, log_dir=sys.argv[1], display="none", max_samples=1, retry_on_error=1, log_buffer=1)
