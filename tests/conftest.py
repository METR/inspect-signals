from pathlib import Path

import pytest

from tests import tasks


@pytest.fixture(scope="session")
def scripted_log(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return Path(tasks.run_scripted_task(tmp_path_factory.mktemp("scripted")).location)
