"""A disk that fills in the middle of a batch, then has room again. Its own process, because it
lowers this process's file-size limit to make a write stop part-way.

    python -m tests.run_disk_full <directory>

Prints how many times each of the eleven signals is read back from the directory.
"""

from __future__ import annotations

import asyncio
import json
import resource
import sys
from collections import Counter

from metr_signals import Buffered, DirectoryWriter, Publisher, SignalsNotWritten, read_signals


async def main(directory: str) -> None:
    publisher = Publisher("/test/run")

    def signal(n: int):
        return publisher.signal(
            "org.metr.test.thing.v1", "stream", "2026-12-02T00:00:00+00:00", {"n": n, "pad": "x" * 3000}
        )

    out = Buffered(DirectoryWriter(directory), retry_after=0.1)
    out.put([signal(0)])
    await out.flush(5)

    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    resource.setrlimit(resource.RLIMIT_FSIZE, (20_000, hard))  # the file may grow to about six lines
    out.put([signal(n) for n in range(1, 11)])  # one batch of ten
    try:
        await out.flush(0.5)
        raise AssertionError("the flush should not succeed while the disk is full")
    except SignalsNotWritten:
        pass
    resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))
    await out.flush(5)
    await out.close()

    read = [(s.data or {})["n"] for s in read_signals(directory)]
    print(json.dumps({"order": read, "copies": sorted(Counter(read).values())}))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
