"""`BatchProcessor`'s lifecycle: one test for each way through its states.

Ready -> Retrying -> Ready            the worker retries on its own clock
Ready | Retrying -> Draining -> Closed(lost=0)   once the exporter has shut down
Retrying -> Draining -> Closed(lost=n)   the deadline passes
Ready -> Retrying                     also when the exporter raises
"""

from __future__ import annotations

import asyncio
import logging
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path

import pytest

from metr_signals import BatchProcessor, Closed, Draining, Failure, Ready, Retrying, Signal, read_signals
from tests.destinations import Destination, Numbered, n_of

REPO = Path(__file__).parent.parent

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
        assert await processor.force_flush(60) and await processor.shutdown(60), "both return at once when closed"

        # A signal emitted after shutdown is not taken. It is lost, it is counted, and a wait says so at once.
        processor.emit(numbered(1)[0])
        assert destination.has == [0, 1, 2] and processor.state == Closed(lost=1)
        assert not await asyncio.wait_for(processor.force_flush(60), timeout=5)

    asyncio.run(main())


def test_signals_emitted_while_an_export_is_running_follow_it_in_order() -> None:
    class Slow(Destination):
        def __init__(self) -> None:
            super().__init__()
            self.started, self.go_on = threading.Event(), threading.Event()

        def export(self, signals: Sequence[Signal]) -> list[Failure]:
            self.started.set()
            self.go_on.wait()
            return super().export(signals)

    async def main() -> None:
        numbered, destination = Numbered(), Slow()
        processor = BatchProcessor(destination)
        processor.emit(numbered(1)[0])
        await until(destination.started.is_set)
        for signal in numbered(3):
            processor.emit(signal)
        destination.go_on.set()
        assert await processor.shutdown(5)
        assert destination.has == [0, 1, 2, 3] and processor.state == Closed(lost=0)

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
        # A second shutdown changes nothing: the first deadline stands, though this one asks for less.
        again = asyncio.create_task(processor.shutdown(0.1))
        await asyncio.sleep(1.5)
        assert isinstance(processor.state, Draining) and not again.done()

        destination.down = False
        assert await shutdown and await again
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
    assert "2 signal(s) were never written and are lost: down" in caplog.text


def test_a_drain_with_no_deadline_takes_the_first_one_it_is_given() -> None:
    async def main() -> None:
        numbered, destination = Numbered(), Destination()
        processor = BatchProcessor(destination, retry_after=0.05)
        destination.down = True
        processor.emit(numbered(1)[0])
        forever = asyncio.create_task(processor.shutdown())
        await until(lambda: isinstance(processor.state, Draining))
        forever.cancel()  # as a run that is stopped cancels whoever was waiting
        assert not await asyncio.wait_for(processor.shutdown(0.2), timeout=5)
        assert processor.state == Closed(lost=1)

    asyncio.run(main())


def test_shutdown_returns_once_the_exporter_has_shut_down() -> None:
    class SlowToClose(Destination):
        def shutdown(self) -> None:
            time.sleep(0.3)  # as one that sends what it has buffered, or closes a connection
            super().shutdown()

    async def main() -> None:
        numbered, destination = Numbered(), SlowToClose()
        processor = BatchProcessor(destination)
        processor.emit(numbered(1)[0])
        assert await processor.shutdown(5)
        assert destination.is_shut_down and processor.state == Closed(lost=0)

    asyncio.run(main())


def test_shutdown_ends_at_its_deadline_though_an_export_never_returns() -> None:
    class Stuck(Destination):
        def __init__(self) -> None:
            super().__init__()
            self.let_go = threading.Event()

        def export(self, signals: Sequence[Signal]) -> list[Failure]:
            self.let_go.wait()
            return super().export(signals)

    async def main() -> None:
        numbered, destination = Numbered(), Stuck()
        processor = BatchProcessor(destination)
        for signal in numbered(2):
            processor.emit(signal)
        started = time.monotonic()
        assert not await processor.shutdown(0.2)
        # A second past the deadline, without the worker.
        assert 1.2 <= time.monotonic() - started < 3
        assert isinstance(processor.state, Closed) and processor.state.lost >= 1

        # The export does return, late, having written everything: then nothing was lost after all.
        destination.let_go.set()
        await until(lambda: processor.state == Closed(lost=0))
        assert destination.has == [0, 1]

    asyncio.run(main())


def test_a_program_that_exits_without_shutdown_still_writes_what_is_queued(tmp_path: Path) -> None:
    program = (
        "from metr_signals import BatchProcessor, DirectoryExporter, Producer\n"
        f"processor = BatchProcessor(DirectoryExporter({str(tmp_path)!r}))\n"
        "producer = Producer('/test/run')\n"
        "for n in range(2000):\n"
        "    processor.emit(producer.signal('org.metr.test.thing.v1', 's', '2026-12-02T00:00:00+00:00', {'n': n}))\n"
    )
    subprocess.run([sys.executable, "-c", program], cwd=REPO, check=True, timeout=60)
    assert n_of(read_signals(tmp_path)) == list(range(2000))


def test_an_exporter_that_raises_is_tried_again_like_a_destination_that_is_down(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class RaisesTwice(Destination):
        def export(self, signals: Sequence[Signal]) -> list[Failure]:
            if self.calls < 2:
                self.calls += 1
                raise RuntimeError("an exporter returns failures, it does not raise")
            return super().export(signals)

    async def main() -> None:
        numbered, destination = Numbered(), RaisesTwice()
        processor = BatchProcessor(destination, retry_after=0.05)
        for signal in numbered(3):
            processor.emit(signal)
        # Nobody asks again: the worker's own clock does, and nothing is lost or out of order.
        await until(lambda: destination.has == [0, 1, 2] and processor.state == Ready())
        assert await processor.shutdown(5)
        assert processor.state == Closed(lost=0)

    with caplog.at_level(logging.WARNING, logger="metr_signals.processors"):
        asyncio.run(main())
    assert "trying again: the exporter raised RuntimeError" in caplog.text


def test_behind_once_a_signal_has_gone_unwritten_for_longer_than_the_tolerance() -> None:
    async def main() -> None:
        numbered, destination = Numbered(), Destination()
        processor = BatchProcessor(destination, tolerance=0.3, retry_after=0.05)
        processor.emit(numbered(1)[0])
        assert await processor.force_flush(5) and not processor.behind

        destination.down = True
        processor.emit(numbered(1)[0])
        await until(lambda: isinstance(processor.state, Retrying))
        # Unwritten, but not for long enough yet: a producer goes on without waiting.
        assert not processor.behind
        await asyncio.sleep(0.4)
        assert processor.behind
        # A signal emitted now is young, but the old one is still unwritten.
        processor.emit(numbered(1)[0])
        assert processor.behind

        destination.down = False
        assert await processor.force_flush(5) and not processor.behind
        assert await processor.shutdown(5) and not processor.behind

        # Closed, and a signal emitted now is lost: whoever emitted it should not go on.
        processor.emit(numbered(1)[0])
        assert processor.behind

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
