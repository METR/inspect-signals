"""metr-signals: check that logs survive the trip through signals, and convert either way.

metr-signals check <log.eval> [<log.eval> ...]   each sample to signals and back; lists what differs
metr-signals from-log <log.eval> <directory>     write a log's signals to a directory
metr-signals to-log <directory> <out.eval>       rebuild a log from a directory of signals
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys

from inspect_ai.log import write_eval_log

from metr_signals.inspect.check import check_log
from metr_signals.inspect.convert import log_from_signals, signals_from_log
from metr_signals.writers import DirectoryWriter, read_signals


async def _write(log: str, directory: str, job: str | None) -> int:
    writer = DirectoryWriter(directory)
    count = 0
    batch = []
    for signal in signals_from_log(log, job):
        batch.append(signal)
        if len(batch) == 500:
            await writer.write(batch)
            count, batch = count + len(batch), []
    await writer.write(batch)
    await writer.close()
    return count + len(batch)


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="metr-signals", description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check")
    check.add_argument("logs", nargs="+")
    from_log = commands.add_parser("from-log")
    from_log.add_argument("log")
    from_log.add_argument("directory")
    from_log.add_argument("--job", help="the Hawk job the log belongs to, if any")
    to_log = commands.add_parser("to-log")
    to_log.add_argument("directory")
    to_log.add_argument("out")
    args = parser.parse_args()

    if args.command == "check":
        clean = True
        for path in args.logs:
            report = check_log(path)
            clean = clean and not (
                report["samples_that_differ"] or report["samples_that_failed"] or report["header_differing_paths"]
            )
            print(json.dumps(report))
        sys.exit(0 if clean else 1)
    if args.command == "from-log":
        print(asyncio.run(_write(args.log, args.directory, args.job)), "signals")
    if args.command == "to-log":
        write_eval_log(log_from_signals(read_signals(args.directory)), args.out)
        print("wrote", args.out)


if __name__ == "__main__":
    main()
