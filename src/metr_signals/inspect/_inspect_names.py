"""The Inspect names this package uses that stock Inspect keeps private.

METR's fork exports them (https://github.com/METR/inspect_ai/pull/60). Stock Inspect, from 0.3.292,
defines the same objects under the private names below.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping

from inspect_ai.event import Event
from inspect_ai.log import Transcript

try:
    from inspect_ai.log import (
        CallPoolIndex,
        MessagePoolIndex,
        condense_model_event_with_indices,
        resolve_event_calls,
    )
except ImportError:
    from inspect_ai.event._pool_index import (
        CallPoolIndex,
        MessagePoolIndex,
        condense_model_event_with_indices,
    )
    from inspect_ai.log._condense import resolve_event_calls

__all__ = [
    "CallPoolIndex",
    "MessagePoolIndex",
    "condense_model_event_with_indices",
    "resolve_event_calls",
    "subscribe_store",
]


def subscribe_store(transcript: Transcript, callback: Callable[[Event, Mapping[str, str]], None]) -> Callable[[], None]:
    """Call `callback` with each event the transcript records and the attachments its call references.

    Returns the function that ends the subscription.
    """
    if hasattr(transcript, "subscribe_store"):
        return transcript.subscribe_store(callback)
    return transcript._subscribe_store(callback)  # pyright: ignore[reportPrivateUsage]
