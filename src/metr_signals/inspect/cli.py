"""metr-signals: look at a directory's signals, and check that logs survive becoming signals.

metr-signals show [--follow] <directory>         one line per signal, in the order written
metr-signals check <log.eval> [<log.eval> ...]   each sample to signals and back; lists what differs
"""

from __future__ import annotations

import argparse
import json
import sys
import time

from metr_signals.exporters import read_signals
from metr_signals.inspect.check import check_log, passed
from metr_signals.inspect.produce import name_of
from metr_signals.signal import Signal


def _line(signal: Signal) -> str:
    data = signal.data or {}
    about = data.get("function") or data.get("model") or data.get("name") or ""
    note = "in progress" if data.get("pending") else ""
    kind, stream = signal.source.rsplit("/", 2)[-2:]
    return f"{kind}/{stream[:8]:<9} {signal.sequence[-4:]}  {name_of(signal):<22} {str(about)[:28]:<28} {note}".rstrip()


def _show(directory: str, follow: bool) -> None:
    # By id, not by how many: files are read in name order, so a line added to an earlier file
    # comes before lines already printed.
    shown: set[str] = set()
    while True:
        for signal in read_signals(directory):
            if signal.id not in shown:
                shown.add(signal.id)
                print(_line(signal), flush=True)
        if not follow:
            return
        time.sleep(0.2)


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="metr-signals", description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    show = commands.add_parser("show")
    show.add_argument("directory")
    show.add_argument("--follow", action="store_true", help="keep printing signals as they are written")
    check = commands.add_parser("check")
    check.add_argument("logs", nargs="+")
    args = parser.parse_args()

    if args.command == "show":
        _show(args.directory, args.follow)
    if args.command == "check":
        clean = True
        for path in args.logs:
            report = check_log(path)
            print(json.dumps(report), flush=True)
            clean = clean and passed(report)
        sys.exit(0 if clean else 1)
