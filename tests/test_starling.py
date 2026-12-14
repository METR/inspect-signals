from __future__ import annotations

import datetime
import json
import math
import pathlib
import threading
from typing import Any, cast, final, override

import inspect_ai
import inspect_ai._util.registry as inspect_registry
import inspect_ai.dataset
import inspect_ai.event
import inspect_ai.hooks
import inspect_ai.log
import inspect_ai.model
import inspect_ai.solver
import inspect_ai.util
import pytest
from inspect_ai import eval as inspect_eval
from metr_starling import client, protocol  # pyright: ignore[reportMissingTypeStubs]

import metr_signals.signal
from metr_signals import starling

JOB = "job-1"
BLOB_PREFIX = f"s3://bucket/evals/{JOB}/.starling"


@final
class _Publisher:
    def __init__(self) -> None:
        self.entries: list[client.Entry] = []
        self.stopped: dict[str, str] = {}
        self.dropped = 0
        self.flush_threads: list[int] = []

    def put(self, entry: client.Entry) -> client.Receipt:
        self.entries.append(entry)
        receipt = client.Receipt()
        receipt.settle(None)
        return receipt

    def flush(self, timeout: float = 30.0) -> bool:
        del timeout
        self.flush_threads.append(threading.get_ident())
        return not self.stopped


def _exporter() -> tuple[starling.StarlingExporter, _Publisher]:
    publisher = _Publisher()
    return starling.StarlingExporter(cast(client.Publisher, cast(object, publisher)), BLOB_PREFIX), publisher


@pytest.mark.parametrize("log_images", [False, True])
@pytest.mark.parametrize("replay", [False, True])
def test_real_inspect_producer_preserves_context_and_binding(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, log_images: bool, replay: bool
) -> None:
    monkeypatch.delenv("METR_SIGNALS_TO", raising=False)
    monkeypatch.setenv("METR_SIGNALS_JOB", "overridden-job")
    exporter, publisher = _exporter()
    image = "data:image/png;base64,AAAA"
    user = inspect_ai.model.ChatMessageUser(content=[inspect_ai.model.ContentImage(image=image)])

    @inspect_ai.util.subtask("isolated")
    async def child() -> None:
        inspect_ai.util.store().set("instructions", "child: reject")
        inspect_ai.util.store().set("screenshot", image)
        await inspect_ai.model.get_model().generate([user])

    @inspect_ai.solver.solver
    def generate() -> inspect_ai.solver.Solver:
        async def solve(
            state: inspect_ai.solver.TaskState, generate: inspect_ai.solver.Generate
        ) -> inspect_ai.solver.TaskState:
            del generate
            state.store.set("instructions", "root: approve")
            state.store.set("screenshot", image)
            await inspect_ai.model.get_model().generate([user])
            await child()
            for event in inspect_ai.log.transcript().events:
                if isinstance(event, inspect_ai.event.ModelEvent) and event.uuid:
                    reports = [
                        entry
                        for entry in publisher.entries
                        if entry.metadata.get("originid") == event.uuid
                        and entry.metadata["type"] == starling.MODEL_TYPE
                        and not json.loads(cast(bytes, entry.entry["Data"])).get("pending")
                    ]
                    assert reports and starling.published_id(event.uuid) == reports[0].id
                    assert starling.STORE_METADATA not in (event.metadata or {})
            return state

        return solve

    name = "starling_signals_integration"

    @inspect_ai.hooks.hooks(name, "Inspect-signals integration")
    class StarlingHook(starling.starling_hook(exporter, JOB)):
        @override
        async def on_sample_init(self, data: inspect_ai.hooks.SampleInit) -> None:
            if replay:
                inspect_ai.util.store().set("instructions", "ROOT: wrong for replay")
                await child()

    try:
        [log] = inspect_eval(
            inspect_ai.Task(dataset=[inspect_ai.dataset.Sample(input="solve")], solver=generate()),
            model="mockllm/agent",
            log_dir=str(tmp_path),
            log_images=log_images,
        )
    finally:
        registry = vars(inspect_registry)["_registry"]
        for key in list(registry):
            if key.endswith(f"/{name}"):
                del registry[key]

    assert log.status == "success", log.error
    assert publisher.flush_threads and threading.get_ident() not in publisher.flush_threads
    assert all(
        entry.metadata["job"] == JOB and entry.source.startswith(f"/runner/{JOB}/") for entry in publisher.entries
    )
    records = [(entry, json.loads(cast(bytes, entry.entry["Data"]))) for entry in publisher.entries]
    models = [
        (entry, body)
        for entry, body in records
        if entry.metadata["type"] == starling.MODEL_TYPE and not body.get("pending")
    ]
    first_by_origin: dict[str, tuple[client.Entry, dict[str, Any]]] = {}
    for entry, body in models:
        first_by_origin.setdefault(entry.metadata["originid"], (entry, body))
    assert len(first_by_origin) == 2 + replay and len(models) > len(first_by_origin)
    if replay:
        origin, (_, body) = next(iter(first_by_origin.items()))
        assert starling.STORE_METADATA not in (body.get("metadata") or {})
        del first_by_origin[origin]
    assert [body["metadata"][starling.STORE_METADATA]["instructions"] for _, body in first_by_origin.values()] == [
        "root: approve",
        "child: reject",
    ]
    assert all(
        body["metadata"][starling.STORE_METADATA]["instructions"]
        == first_by_origin[entry.metadata["originid"]][1]["metadata"][starling.STORE_METADATA]["instructions"]
        for entry, body in models
        if entry.metadata["originid"] in first_by_origin
    )
    expected_image = image if log_images else "<base64-data-removed>"
    assert all(
        body["metadata"][starling.STORE_METADATA]["screenshot"] == expected_image
        for _, body in models
        if starling.STORE_METADATA in (body.get("metadata") or {})
    )
    pool = [body["message"] for entry, body in records if entry.metadata["type"] == protocol.MESSAGE_TYPE]
    assert pool[0]["content"][0]["image"] == expected_image
    assert all(body["input_refs"] == [[0, 1]] for _, body in models)
    assert len({entry.source for entry, _ in models}) == 1
    assert all(entry.metadata["dataschema"].startswith("urn:metr:inspect:") for entry, _ in models)
    types = {entry.metadata["type"] for entry in publisher.entries}
    assert {
        "org.metr.inspect.task_start.v1",
        "org.metr.inspect.task_end.v1",
        "org.metr.inspect.sample_attempt_start.v1",
        "org.metr.inspect.sample_end.v1",
    } <= types


def test_exporter_keeps_signal_identity_and_random_deduplication(
    caplog: pytest.LogCaptureFixture,
) -> None:
    exporter, publisher = _exporter()
    signal = metr_signals.signal.Producer(f"/runner/{JOB}/run", JOB).signal(
        type="org.metr.inspect.info.v1",
        stream="sample/example",
        time=datetime.datetime.now(datetime.UTC),
        data={"number": math.nan, "literal": {"$numberDouble": "NaN"}},
    )
    assert exporter.export([signal]) == []
    (entry,) = publisher.entries
    assert entry.id == str(signal.id)
    deduplication_id = entry.entry.get("SystemMetadata", {}).get("DeduplicationId")
    assert deduplication_id is not None and deduplication_id != entry.id
    body = protocol.decode(json.loads(cast(bytes, entry.entry["Data"])))
    assert math.isnan(body["number"])
    assert body["literal"] == {"$numberDouble": "NaN"}

    publisher.stopped = {entry.source: "ValidationError"}
    publisher.dropped = 3
    exporter.shutdown()
    assert "3 dropped" in caplog.text and entry.source in caplog.text
