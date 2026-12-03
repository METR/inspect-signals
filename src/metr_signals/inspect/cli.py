"""metr-signals: look at a directory's signals, and check that logs survive becoming signals.

metr-signals show [--follow] <directory>         one line per signal, in the order written
metr-signals check <log.eval> [<log.eval> ...]   each sample to signals and back; lists what differs
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from metr_signals.exporters import read_signals
from metr_signals.inspect.check import CONVERSION_ERRORS, check_log, passed, reason
from metr_signals.inspect.produce import name_of
from metr_signals.signal import Signal


def _line(signal: Signal) -> str:
    data = signal.data or {}
    # One printable line whatever the text holds: a name can carry a newline or half a surrogate pair.
    about = " ".join(str(data.get("function") or data.get("model") or data.get("name") or "").split())
    note = "in progress" if data.get("pending") else ""
    kind, _, stream = signal.source.rpartition("/")
    line = f"{kind.rpartition('/')[2]}/{stream[:8]:<9} {signal.sequence[-4:]}  {name_of(signal):<22} {about[:28]:<28} {note}"
    return line.rstrip().encode(errors="backslashreplace").decode()


def _show(directory: str, follow: bool) -> None:
    # By id, not by how many: files are read in name order, so a line added to an earlier file
    # comes before lines already printed.
    shown: set[str] = set()
    while True:
        try:
            signals = read_signals(directory)
        except FileNotFoundError as error:
            if not follow:
                sys.exit(str(error))
            signals = []  # the run has not made the directory yet
        for signal in signals:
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
            try:
                report = check_log(path)
            except (*CONVERSION_ERRORS, OSError) as error:
                # A log that cannot be read at all: say so, and go on to the next.
                print(json.dumps({"file": Path(path).name, "error": reason(error)}), flush=True)
                clean = False
                continue
            print(json.dumps(report), flush=True)
            clean = clean and passed(report)
        sys.exit(0 if clean else 1)
