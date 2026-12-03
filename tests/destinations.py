"""Signals to send and a scripted destination to send them to, for the exporter and processor tests.

The destination stands in for one that is down or refuses a signal, the one place those tests
do not use the real thing.
"""

from __future__ import annotations

from collections.abc import Sequence

from metr_signals import Failure, Publisher, Signal


class Numbered:
    """Makes signals whose bodies are `{"n": 0}`, `{"n": 1}`, …, all of one stream."""

    def __init__(self) -> None:
        self._publisher = Publisher("/test/run")
        self._n = 0

    def __call__(self, count: int, pad: int = 0) -> list[Signal]:
        """The next `count` signals, each body made `pad` bytes longer if asked."""
        signals: list[Signal] = []
        for _ in range(count):
            body = {"n": self._n, **({"pad": "x" * pad} if pad else {})}
            signals.append(
                self._publisher.signal("org.metr.test.thing.v1", "stream", "2026-12-02T00:00:00+00:00", body)
            )
            self._n += 1
        return signals


def n_of(signals: Sequence[Signal]) -> list[int]:
    return [(signal.data or {})["n"] for signal in signals]


class Destination:
    """Takes every signal, unless `down` (a retriable failure) or the signal's n is in `refuses` (not retriable)."""

    def __init__(self, refuses: Sequence[int] = ()) -> None:
        self.took: list[Signal] = []
        self.calls = 0
        self.down = False
        self.refuses = refuses
        self.is_shut_down = False

    @property
    def has(self) -> list[int]:
        return n_of(self.took)

    def export(self, signals: Sequence[Signal]) -> list[Failure]:
        self.calls += 1
        if self.down:
            return [Failure(signal, True, "down") for signal in signals]
        refused = [signal for signal in signals if (signal.data or {}).get("n") in self.refuses]
        self.took += [signal for signal in signals if signal not in refused]
        return [Failure(signal, False, "refused") for signal in refused]

    def shutdown(self) -> None:
        self.is_shut_down = True
