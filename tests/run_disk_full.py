"""A disk that fills in the middle of a write, then has room again. Its own process, because it
lowers this process's file-size limit to make a write stop part-way.

    python -m tests.run_disk_full <directory>

Emits eleven signals through a `BatchProcessor` and prints the order they are read back in,
and how many lines of the file are not whole signals.
"""

from __future__ import annotations

import asyncio
import json
import resource
import sys
from pathlib import Path

from metr_signals import BatchProcessor, DirectoryExporter, Publisher, read_signals


async def main(directory: str) -> None:
    publisher = Publisher("/test/run")
    processor = BatchProcessor(DirectoryExporter(directory), retry_after=0.1)

    def emit(n: int) -> None:
        body = {"n": n, "pad": "x" * 3000}
        processor.emit(publisher.signal("org.metr.test.thing.v1", "stream", "2026-12-02T00:00:00+00:00", body))

    emit(0)
    if not await processor.force_flush(5):
        raise AssertionError("the first signal should be written while there is room")
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    resource.setrlimit(resource.RLIMIT_FSIZE, (20_000, hard))  # the file may grow to about six lines
    for n in range(1, 11):
        emit(n)
    if await processor.force_flush(0.5):
        raise AssertionError("the flush should not succeed while the disk is full")
    resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
    if not await processor.shutdown(10):
        raise AssertionError("with room again, shutdown should write what is left")

    lines = next(Path(directory).glob("*.jsonl")).read_bytes().splitlines()
    half_lines = sum(1 for line in lines if not line.endswith(b"}"))
    print(json.dumps({"order": [(s.data or {})["n"] for s in read_signals(directory)], "half_lines": half_lines}))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
