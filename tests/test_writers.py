"""`Buffered` and the local directory, against destinations that fail the ways real ones do.

The inner writers here are scripted stand-ins for a destination, the one place these tests do
not use the real thing: a bus that is down, throttles some entries of a batch, or refuses one.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import threading
from collections.abc import Sequence
from pathlib import Path

import pytest

from metr_signals import Buffered, DirectoryWriter, Publisher, Signal, SignalsNotWritten, read_signals

REPO = Path(__file__).parent.parent
# One test here kills the sending thread on purpose, and pytest reports that in whichever test
# is running when the thread finishes dying.
pytestmark = pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")


def numbered(count: int, start: int = 0) -> list[Signal]:
    publisher = numbered.publisher  # type: ignore[attr-defined]
    return [
        publisher.signal("org.metr.test.thing.v1", "stream", "2026-12-02T00:00:00+00:00", {"n": n})
        for n in range(start, start + count)
    ]


@pytest.fixture(autouse=True)
def one_publisher() -> None:
    numbered.publisher = Publisher("/test/run")  # type: ignore[attr-defined]


def n_of(signals: Sequence[Signal]) -> list[int]:
    return [(signal.data or {})["n"] for signal in signals]


class Destination:
    """Takes what `refuse` lets through. `refuse` is given each batch and raises what a destination would."""

    def __init__(self) -> None:
        self.has: list[int] = []
        self.calls = 0
        self.hold = threading.Event()
        self.hold.set()

    def refuse(self, signals: Sequence[Signal]) -> tuple[Sequence[Signal], Sequence[Signal], str]:
        return (), (), ""

    async def write(self, signals: Sequence[Signal]) -> None:
        self.hold.wait()
        self.calls += 1
        unwritten, rejected, reason = self.refuse(signals)
        out = {signal.id for signal in [*unwritten, *rejected]}
        self.has += n_of([signal for signal in signals if signal.id not in out])
        if out:
            raise SignalsNotWritten(unwritten, reason, rejected)


def test_flush_waits_for_signals_that_had_to_be_sent_again() -> None:
    class DownThenThrottling(Destination):
        def refuse(self, signals: Sequence[Signal]) -> tuple[Sequence[Signal], Sequence[Signal], str]:
            if self.calls == 1:
                return signals, (), "down"
            if self.calls == 2:
                return [signal for signal in signals if (signal.data or {})["n"] in (1, 2)], (), "throttled"
            return (), (), ""

    async def main() -> None:
        destination = DownThenThrottling()
        destination.hold.clear()
        out = Buffered(destination, retry_after=0.05)
        out.put(numbered(5))
        flush = asyncio.create_task(out.flush(10))
        await asyncio.sleep(0.05)
        out.put(numbered(5, start=5))  # after the flush began, so not the flush's to wait for
        destination.hold.set()
        await flush
        # 1 and 2 arrive last, and the flush that was asked about them waited until they had.
        assert destination.has == [0, 3, 4, 5, 6, 7, 8, 9, 1, 2]
        await out.close()

    asyncio.run(main())


def test_a_rejected_signal_is_reported_by_the_next_flush_and_not_sent_again() -> None:
    class RefusesThree(Destination):
        def refuse(self, signals: Sequence[Signal]) -> tuple[Sequence[Signal], Sequence[Signal], str]:
            return (), [signal for signal in signals if (signal.data or {})["n"] == 3], "refused"

    async def main() -> None:
        destination = RefusesThree()
        out = Buffered(destination, retry_after=0.05)
        out.put(numbered(5))
        with pytest.raises(SignalsNotWritten) as raised:
            await out.flush(5)
        assert n_of(raised.value.rejected) == [3] and raised.value.unwritten == []
        out.put(numbered(2, start=5))
        await out.flush(5)
        assert destination.has == [0, 1, 2, 4, 5, 6]
        await out.close()

    asyncio.run(main())


def test_flush_gives_up_after_its_timeout_and_names_what_is_not_written() -> None:
    class Down(Destination):
        def refuse(self, signals: Sequence[Signal]) -> tuple[Sequence[Signal], Sequence[Signal], str]:
            return signals, (), "down"

    async def main() -> None:
        out = Buffered(Down(), retry_after=0.05, close_seconds=0.1)
        out.put(numbered(3))
        with pytest.raises(SignalsNotWritten, match="down") as raised:
            await out.flush(0.2)
        assert n_of(raised.value.unwritten) == [0, 1, 2]
        with pytest.raises(SignalsNotWritten):
            await out.close()

    asyncio.run(main())


def test_a_writer_that_raises_something_else_ends_the_stream_where_it_can_be_seen() -> None:
    class Broken(Destination):
        def refuse(self, signals: Sequence[Signal]) -> tuple[Sequence[Signal], Sequence[Signal], str]:
            raise RuntimeError("not what a writer may raise")

    async def main() -> None:
        out = Buffered(Broken())
        out.put(numbered(2))
        # At once, not after the timeout.
        with pytest.raises(SignalsNotWritten, match="the sending thread stopped"):
            await asyncio.wait_for(out.flush(60), timeout=5)
        with pytest.raises(SignalsNotWritten, match="the sending thread stopped"):
            out.put(numbered(1, start=2))

    asyncio.run(main())


def test_close_sends_what_is_left_and_refuses_what_comes_after() -> None:
    async def main() -> None:
        destination = Destination()
        out = Buffered(destination)
        out.put(numbered(3))
        await out.close()
        assert destination.has == [0, 1, 2]
        with pytest.raises(SignalsNotWritten, match="closed"):
            out.put(numbered(1, start=3))

    asyncio.run(main())


def test_a_disk_that_fills_in_the_middle_of_a_batch(tmp_path: Path) -> None:
    done = subprocess.run(
        [sys.executable, "-m", "tests.run_disk_full", str(tmp_path / "signals")],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    read = json.loads(done.stdout)
    assert read == {"order": list(range(11)), "copies": [1] * 11}
    # The file itself holds the half line and the signals written twice.
    lines = b"".join(path.read_bytes() for path in (tmp_path / "signals").glob("*.jsonl")).splitlines()
    assert len(lines) > 11


def test_reading_a_file_with_a_line_cut_inside_a_character(tmp_path: Path) -> None:
    async def write(writer: DirectoryWriter, signals: list[Signal]) -> None:
        await writer.write(signals)
        await writer.close()

    asyncio.run(write(DirectoryWriter(tmp_path), numbered(1)))
    (path,) = tmp_path.glob("*.jsonl")
    whole = path.read_bytes()
    cut = '{"specversion":"1.0","data":{"text":"é'.encode()[:-1]

    # Cut and left, as by a process that was killed.
    path.write_bytes(whole + cut)
    assert n_of(read_signals(tmp_path)) == [0]

    # Cut, then ended and followed by the next batch, as by a writer whose disk filled.
    asyncio.run(write(DirectoryWriter(tmp_path / "next"), numbered(1, start=1)))
    (after,) = (tmp_path / "next").glob("*.jsonl")
    path.write_bytes(whole + cut + b"\n" + after.read_bytes())
    assert n_of(read_signals(tmp_path)) == [0, 1]
