"""`BatchProcessor`'s lifecycle: one test for each way through its states.

Ready -> Retrying -> Ready            the worker retries on its own clock
Ready | Retrying -> Draining -> Closed(lost=0)
Retrying -> Draining -> Closed(lost=n)   the deadline passes
any -> Closed(lost=n)                 the exporter raises
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Sequence

import pytest

from metr_signals import BatchProcessor, Closed, Draining, Failure, Ready, Retrying, Signal
from tests.destinations import Destination, Numbered

# One test here makes the worker thread die on purpose, and pytest reports that in whichever
# test is running when the thread has finished dying.
pytestmark = pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")


async def until(true: Callable[[], bool], seconds: float = 5.0) -> None:
    """Wait for something the worker does on its own, with nobody asking it to."""
    deadline = time.monotonic() + seconds
    while not true():
        assert time.monotonic() < deadline, "the worker never got there"
        await asyncio.sleep(0.01)


def test_ready_exports_what_is_emitted_and_shutdown_ends_in_closed() -> None:
    async def main() -> None:
        numbered, destination = Numbered(), Destination()
        processor = BatchProcessor(destination)
        for signal in numbered(3):
            processor.emit(signal)
        assert await processor.force_flush(5)
        assert destination.has == [0, 1, 2] and processor.state == Ready()

        assert await processor.shutdown(5)
        assert processor.state == Closed(lost=0) and destination.is_shut_down
        # Nothing is taken after shutdown, and a wait for it says so at once.
        processor.emit(numbered(1)[0])
        assert destination.has == [0, 1, 2]

    asyncio.run(main())


def test_retrying_exports_again_on_its_own_clock_and_drops_what_was_refused(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def main() -> None:
        numbered, destination = Numbered(), Destination(refuses=[3])
        processor = BatchProcessor(destination, retry_after=0.05)
        destination.down = True
        for signal in numbered(5):
            processor.emit(signal)
        assert not await processor.force_flush(0.3)
        assert isinstance(processor.state, Retrying) and processor.state.reason == "down"
        assert destination.has == [] and destination.calls >= 3

        # The destination comes back. Nobody emits, flushes or waits: the worker's own clock
        # brings the retry.
        destination.down = False
        await until(lambda: processor.state == Ready())
        # In order, without the one the destination refused, which was dropped.
        assert destination.has == [0, 1, 2, 4]
        assert await processor.shutdown(5)

    with caplog.at_level(logging.WARNING, logger="metr_signals.processors"):
        asyncio.run(main())
    # Said once when it starts and once when it is over, not once per attempt.
    assert caplog.text.count("not written, trying again: down") == 1
    assert caplog.text.count("signals are being written again") == 1
    assert "1 signal(s) refused and dropped, the last org.metr.test.thing.v1" in caplog.text


def test_draining_writes_what_is_left_when_the_destination_comes_back_in_time() -> None:
    async def main() -> None:
        numbered, destination = Numbered(), Destination()
        processor = BatchProcessor(destination, retry_after=0.05)
        destination.down = True
        for signal in numbered(2):
            processor.emit(signal)
        await until(lambda: isinstance(processor.state, Retrying))

        shutdown = asyncio.create_task(processor.shutdown(10))
        await until(lambda: isinstance(processor.state, Draining))
        destination.down = False
        assert await shutdown
        assert processor.state == Closed(lost=0) and destination.has == [0, 1]

    asyncio.run(main())


def test_draining_ends_at_its_deadline_and_says_what_is_lost(caplog: pytest.LogCaptureFixture) -> None:
    async def main() -> None:
        numbered, destination = Numbered(), Destination()
        processor = BatchProcessor(destination, retry_after=0.05)
        destination.down = True
        for signal in numbered(2):
            processor.emit(signal)
        started = time.monotonic()
        assert not await processor.shutdown(0.3)
        assert 0.3 <= time.monotonic() - started < 2
        assert processor.state == Closed(lost=2) and destination.is_shut_down
        assert not await processor.force_flush(60), "a wait on a closed processor does not wait"

    asyncio.run(main())
    assert "2 signal(s) were never written and are lost" in caplog.text


def test_an_exporter_that_raises_ends_in_closed() -> None:
    class Broken(Destination):
        def export(self, signals: Sequence[Signal]) -> list[Failure]:
            raise RuntimeError("an exporter returns failures, it does not raise")

    async def main() -> None:
        numbered, destination = Numbered(), Broken()
        processor = BatchProcessor(destination)
        processor.emit(numbered(1)[0])
        await until(lambda: isinstance(processor.state, Closed))
        assert processor.state == Closed(lost=1) and destination.is_shut_down
        assert not await asyncio.wait_for(processor.force_flush(60), timeout=5)
        assert not await processor.shutdown(60)

    asyncio.run(main())


def test_a_destination_that_refuses_every_signal_holds_nothing() -> None:
    async def main() -> None:
        numbered = Numbered()
        processor = BatchProcessor(Destination(refuses=range(3)))
        for signal in numbered(3):
            processor.emit(signal)
        assert await processor.force_flush(5)
        assert await processor.shutdown(5)
        assert processor.state == Closed(lost=0)

    asyncio.run(main())
