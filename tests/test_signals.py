"""Run a real (scripted) eval with the hook on, then check both directions.

The hook writes signals while the eval runs. Afterwards:
  - the log's own signals rebuild a file identical to Inspect's own read-and-write of the log;
  - the hook's signals alone rebuild the log with the same events and bodies (order aside:
    the hook is handed events when they finish, the log lists them as they start).
"""

from __future__ import annotations

from pathlib import Path

import pytest
from inspect_ai import eval as inspect_eval
from inspect_ai.log import read_eval_log, write_eval_log
from inspect_ai.model import get_model

import metr_signals._registry  # noqa: F401  registers the hook when the package isn't installed
from metr_signals.check import check_log
from metr_signals.compare import compare_meaning, compare_stored
from metr_signals.convert import log_from_signals, read_jsonl, signals_from_log
from tests import tasks


@pytest.mark.parametrize(
    ("bounded", "message_limit"),
    [
        pytest.param(False, 14, id="plain"),
        # Hawk's runner setting, with one sample longer than the 100 events Inspect then keeps in memory.
        pytest.param(True, 400, id="bounded-long-sample"),
    ],
)
def test_live_signals_and_file_signals_both_rebuild_the_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bounded: bool, message_limit: int
) -> None:
    live_path = tmp_path / "live.jsonl"
    monkeypatch.setenv("METR_SIGNALS_FILE", str(live_path))
    if bounded:
        monkeypatch.setenv("INSPECT_TRANSCRIPT_BOUNDED", "true")

    logs = inspect_eval(
        tasks.kitchen_task(message_limit),
        model=get_model("mockllm/model", custom_outputs=tasks.scripted),
        log_dir=str(tmp_path / "logs"),
        log_format="eval",
        display="none",
        log_realtime=True,
        log_model_api=True,
        retry_on_error=1,
    )
    original = Path(logs[0].location)
    assert logs[0].status == "success"

    # Sample by sample, through JSON, nothing lost.
    checked = check_log(original)
    assert checked["samples"] == 6
    assert checked["samples_that_differ"] == 0 and checked["samples_that_failed"] == 0
    assert checked["header_differing_paths"] == {}

    # The log's own signals rebuild a file identical to Inspect's own read-and-write.
    control = tmp_path / "control.eval"
    write_eval_log(read_eval_log(str(original), resolve_attachments=True), str(control))
    from_file = tmp_path / "from-file.eval"
    write_eval_log(log_from_signals(signals_from_log(original)), str(from_file))
    assert compare_meaning(original, from_file) == {}
    stored = compare_stored(control, from_file)
    assert stored["members_that_differ"] == {} and not stored["only_in_original"] and not stored["only_in_rebuilt"]

    # The hook's signals alone rebuild the log, order of events aside.
    live = list(read_jsonl(live_path))
    assert {s.source.split("/")[1] for s in live} == {"inspect"}
    for source in {s.source for s in live}:
        numbers = [int(s.sequence) for s in live if s.source == source]
        assert numbers == list(range(1, len(numbers) + 1)), source
    from_live = tmp_path / "from-live.eval"
    write_eval_log(log_from_signals(live), str(from_live))
    assert compare_meaning(original, from_live, ignore_event_order=True) == {}
