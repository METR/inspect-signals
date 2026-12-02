"""metr-signals: look at signals, convert between logs and signals, and check nothing is lost.

metr-signals show [--follow] <directory>         one line per signal, in the order written
metr-signals compare <log.eval> <directory>      rebuild the log from the signals and list what differs
metr-signals check <log.eval> [<log.eval> ...]   each sample to signals and back; lists what differs
metr-signals from-log <log.eval> <directory>     write a log's signals to a directory
metr-signals to-log <directory> <out.eval>       rebuild a log from a directory of signals
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import tempfile
import time
from pathlib import Path

from inspect_ai.log import write_eval_log

from metr_signals.inspect.check import check_log
from metr_signals.inspect.compare import compare_meaning
from metr_signals.inspect.convert import log_from_signals, signals_from_log
from metr_signals.inspect.produce import name_of
from metr_signals.signal import Signal
from metr_signals.writers import DirectoryWriter, read_signals


async def _write(log: str, directory: str, job: str | None) -> int:
    writer = DirectoryWriter(directory)
    count = 0
    batch: list[Signal] = []
    for signal in signals_from_log(log, job):
        batch.append(signal)
        if len(batch) == 500:
            await writer.write(batch)
            count, batch = count + len(batch), []
    await writer.write(batch)
    await writer.close()
    return count + len(batch)


def _line(signal: Signal) -> str:
    data = signal.data or {}
    about = data.get("function") or data.get("model") or data.get("name") or ""
    progress = "in progress" if data.get("pending") else ""
    stream = signal.source.rsplit("/", 2)[-2] + "/" + signal.source.rsplit("/", 1)[-1][:8]
    return f"{stream:<16} {signal.sequence[-4:]}  {name_of(signal):<22} {str(about)[:28]:<28} {progress}".rstrip()


def _show(directory: str, follow: bool) -> None:
    shown = 0
    while True:
        signals = read_signals(directory) if Path(directory).exists() else []
        for signal in signals[shown:]:
            print(_line(signal), flush=True)
        shown = len(signals)
        if not follow:
            return
        time.sleep(0.2)


def _compare(log: str, directory: str) -> bool:
    with tempfile.TemporaryDirectory() as folder:
        rebuilt = Path(folder) / "rebuilt.eval"
        write_eval_log(log_from_signals(read_signals(directory)), str(rebuilt))
        differing = compare_meaning(Path(log), rebuilt)
    print(json.dumps(differing, indent=2) if differing else "the same: every field, and the events in the same order")
    return not differing


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="metr-signals", description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    show = commands.add_parser("show")
    show.add_argument("directory")
    show.add_argument("--follow", action="store_true", help="keep printing signals as they are written")
    compare = commands.add_parser("compare")
    compare.add_argument("log")
    compare.add_argument("directory")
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

    if args.command == "show":
        _show(args.directory, args.follow)
    if args.command == "compare":
        sys.exit(0 if _compare(args.log, args.directory) else 1)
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
