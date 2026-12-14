"""Connect inspect-signals' producer to Starling's publisher.

See https://hawk.metr.org/user-guide/starling-monitors/.
"""

from __future__ import annotations

import logging
import os
import weakref
from collections.abc import Sequence
from typing import final

import inspect_ai.event
import inspect_ai.hooks
import inspect_ai.log
import inspect_ai.util
import inspect_ai.util._store as inspect_store
from metr_starling import client  # pyright: ignore[reportMissingTypeStubs]

import metr_signals.exporters
import metr_signals.inspect.hook
import metr_signals.signal

MODEL_TYPE = "org.metr.inspect.model.v1"
STORE_METADATA = "metr.starling.store"

logger = logging.getLogger(__name__)
_FLUSH_SECONDS = 30.0
_published: weakref.WeakKeyDictionary[inspect_ai.log.Transcript, dict[str, str]] = weakref.WeakKeyDictionary()


def published_id(event_uuid: str) -> str | None:
    """The signal already queued for this transcript's completed model event."""
    return _published.get(inspect_ai.log.transcript(), {}).get(event_uuid)


@final
class StarlingExporter:
    """Queue inspect-signals records; Starling owns ordering, retries and blobs."""

    def __init__(self, publisher: client.Publisher, blob_prefix: str) -> None:
        self.publisher = publisher
        self._blob_prefix = blob_prefix

    def export(self, signals: Sequence[metr_signals.signal.Signal]) -> list[metr_signals.exporters.Failure]:
        for signal in signals:
            if signal.job is None:
                raise ValueError("a Starling signal needs a job")
            body = signal.data
            completed_model = signal.type == MODEL_TYPE and body is not None and not body.get("pending")
            entry = client.build_entry(
                source=signal.source,
                event_type=signal.type,
                subject=signal.subject or "",
                data=body,
                job=signal.job,
                blob_prefix=self._blob_prefix,
                time=signal.time.isoformat(),
                originid=signal.originid,
                causationid=signal.causationid,
            )
            # Keep producer identity/schema; retain the client's random retry token.
            entry.entry["Metadata"] = {
                **entry.metadata,
                **signal.model_dump(
                    mode="json",
                    exclude={"data", "dataref", "datasha256"},
                    exclude_none=True,
                ),
            }
            self.publisher.put(entry)
            if completed_model and signal.originid:
                _published.setdefault(inspect_ai.log.transcript(), {}).setdefault(signal.originid, entry.id)
        return []

    def shutdown(self) -> None:
        if not self.publisher.flush(_FLUSH_SECONDS):
            logger.warning(
                "starling: the run ended with signals unsent (%d dropped, stopped streams: %s)",
                self.publisher.dropped,
                ", ".join(sorted(self.publisher.stopped)) or "none",
            )


def starling_hook(exporter: StarlingExporter, job: str) -> type[metr_signals.inspect.hook.SignalHooks]:
    class StarlingHook(metr_signals.inspect.hook.SignalHooks):
        def __init__(self) -> None:
            super().__init__(lambda: exporter, job=job, transform_event=_with_store)

    return StarlingHook


def _with_store(event: inspect_ai.event.Event, live: bool) -> inspect_ai.event.Event:
    # Only live notifications have the originating Store; catch-up runs in the subscriber's task.
    # Copy before serialization/redaction, without mutating Inspect's recorded event.
    if live and isinstance(event, inspect_ai.event.ModelEvent) and not event.pending:
        return event.model_copy(
            update={
                "metadata": {
                    **(event.metadata or {}),
                    STORE_METADATA: inspect_store.store_jsonable(inspect_ai.util.store()),
                }
            }
        )
    return event


def install_hook() -> None:
    config = client.Config.from_env()
    if config is None:
        return
    exporter = StarlingExporter(client.Publisher(config.bus_arn), config.blob_prefix)
    inspect_ai.hooks.hooks("starling", "Publish Inspect events to Starling")(
        starling_hook(exporter, os.environ["HAWK_JOB_ID"])
    )
    logger.info("inspect-signals Starling hook installed")
