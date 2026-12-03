from pathlib import Path

import pytest

from tests import tasks


@pytest.fixture(scope="session")
def kitchen_log(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return Path(tasks.run_kitchen(tmp_path_factory.mktemp("kitchen")).location)
