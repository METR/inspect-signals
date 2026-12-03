"""metr-signals: look at signals, convert between logs and signals, and check nothing is lost.

metr-signals show [--follow] <directory>         one line per signal, in the order written
metr-signals compare <log.eval> <directory>      rebuild the log's task from the signals and list what differs
metr-signals check <log.eval> [<log.eval> ...]   each sample to signals and back; lists what differs
metr-signals from-log <log.eval> <directory>     write a log's signals to a directory
metr-signals to-log <directory> <out-directory>  rebuild a log for each task the signals are about
"""

from __future__ import annotations

import argparse
import itertools
import json
import sys
import tempfile
import time
from pathlib import Path

from inspect_ai.log import read_eval_log, write_eval_log

from metr_signals.exporters import directory_of, open_exporter, read_signals
from metr_signals.inspect.check import check_log
from metr_signals.inspect.compare import compare_meaning
from metr_signals.inspect.convert import logs_from_signals, signals_from_log
from metr_signals.inspect.produce import name_of
from metr_signals.signal import Signal


def _write(log: str, directory: str, job: str | None) -> int:
    exporter = open_exporter(directory)
    count = 0
    for batch in itertools.batched(signals_from_log(log, job), 500):
        failures = exporter.export(batch)
        if failures:
            raise SystemExit(f"{len(failures)} signal(s) not written: {failures[0].reason}")
        count += len(batch)
    exporter.shutdown()
    return count


def _line(signal: Signal) -> str:
    data = signal.data or {}
    about = data.get("function") or data.get("model") or data.get("name") or ""
    note = "in progress" if data.get("pending") else "data in storage" if signal.dataref else ""
    stream = signal.source.rsplit("/", 2)[-2] + "/" + signal.source.rsplit("/", 1)[-1][:8]
    return f"{stream:<16} {signal.sequence[-4:]}  {name_of(signal):<22} {str(about)[:28]:<28} {note}".rstrip()


def _show(directory: str, follow: bool) -> None:
    directory = directory_of(directory)
    # By id, not by how many: the files are read in name order, so a line added to an earlier
    # file comes before lines already printed.
    shown: set[str] = set()
    while True:
        # The lines alone: `data` that was moved to storage is not fetched to print a line about it.
        signals = read_signals(directory, payloads=False) if Path(directory).exists() else []
        for signal in signals:
            if signal.id not in shown:
                shown.add(signal.id)
                print(_line(signal), flush=True)
        if not follow:
            return
        time.sleep(0.2)


def _compare(log: str, directory: str) -> bool:
    task_id = read_eval_log(log, header_only=True).eval.task_id
    rebuilt_logs = [
        rebuilt for rebuilt in logs_from_signals(read_signals(directory)) if rebuilt.eval.task_id == task_id
    ]
    if not rebuilt_logs:
        print(f"no signals in {directory} for a finished task {task_id}")
        return False
    with tempfile.TemporaryDirectory() as folder:
        rebuilt = Path(folder) / "rebuilt.eval"
        write_eval_log(rebuilt_logs[0], str(rebuilt))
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
    to_log.add_argument("out", help="a directory; one <task id>.eval is written per task")
    args = parser.parse_args()

    if args.command == "show":
        _show(args.directory, args.follow)
    if args.command == "compare":
        sys.exit(0 if _compare(args.log, args.directory) else 1)
    if args.command == "check":
        clean = True
        for path in args.logs:
            report = check_log(path)
            # A sample with no uuid cannot be a stream, so it counts against the log.
            clean = clean and not (
                report["samples_that_differ"]
                or report["samples_that_failed"]
                or report["samples_without_uuid"]
                or report["header_differing_paths"]
            )
            print(json.dumps(report))
        sys.exit(0 if clean else 1)
    if args.command == "from-log":
        print(_write(args.log, args.directory, args.job), "signals")
    if args.command == "to-log":
        Path(args.out).mkdir(parents=True, exist_ok=True)
        for log in logs_from_signals(read_signals(args.directory)):
            out = Path(args.out) / f"{log.eval.task_id}.eval"
            write_eval_log(log, str(out))
            print("wrote", out)


if __name__ == "__main__":
    main()
