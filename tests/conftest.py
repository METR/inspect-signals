from __future__ import annotations

from pathlib import Path

import pytest
from inspect_ai import eval as inspect_eval
from inspect_ai.model import get_model

from tests import tasks


@pytest.fixture(scope="session")
def kitchen_log(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The log of one run of the kitchen-sink task: six samples, one of them retried after an error."""
    [log] = inspect_eval(
        tasks.kitchen_task(message_limit=14),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted),
        log_dir=str(tmp_path_factory.mktemp("kitchen")),
        log_format="eval",
        display="none",
        log_model_api=True,
        retry_on_error=1,
    )
    assert log.status == "success" and len(log.samples or []) == 6
    return Path(log.location)
