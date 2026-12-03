"""The `metr-signals` command. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import click

from metr_signals.exporters import read_signals
from metr_signals.inspect.check import CONVERSION_ERRORS, check_log, passed, reason
from metr_signals.inspect.produce import name_of
from metr_signals.signal import Signal


def _line(signal: Signal) -> str:
    data = signal.data or {}
    # Collapse whitespace and escape what the terminal cannot encode, so each signal prints on one line.
    about = " ".join(str(data.get("function") or data.get("model") or data.get("name") or "").split())
    progress = "in progress" if data.get("pending") else ""
    stream_kind, _, stream_id = signal.source.rpartition("/")
    line = f"{stream_kind.rpartition('/')[2]}/{stream_id[:8]:<9} {signal.sequence[-4:]}  {name_of(signal):<22} {about[:28]:<28} {progress}"
    return line.rstrip().encode(errors="backslashreplace").decode()


@click.group()
def main() -> None:
    """Print a directory's signals, and check that logs survive conversion to signals."""


@main.command()
@click.argument("directory")
@click.option("--follow", is_flag=True, help="Keep printing signals as they are written.")
def show(directory: str, follow: bool) -> None:
    """Print one line per signal in DIRECTORY, ordered by file name, then by line."""
    # Track ids, not a count: a line appended to an earlier file is read before lines already printed.
    shown_ids: set[str] = set()
    while True:
        try:
            signals = read_signals(directory)
        except FileNotFoundError as error:
            if not follow:
                raise click.ClickException(str(error)) from error
            signals = []  # the run has not created the directory yet
        for signal in signals:
            if signal.id not in shown_ids:
                shown_ids.add(signal.id)
                click.echo(_line(signal))
        if not follow:
            return
        time.sleep(0.2)


@main.command()
@click.argument("logs", nargs=-1, required=True)
def check(logs: tuple[str, ...]) -> None:
    """Convert each .eval log in LOGS to signals and back, and print what differs, one JSON line per log.

    Exit 1 if a log cannot be read, or a sample differs or cannot be converted.
    """
    all_passed = True
    for path in logs:
        try:
            report = check_log(path)
        except (*CONVERSION_ERRORS, OSError) as error:
            click.echo(json.dumps({"file": Path(path).name, "error": reason(error)}))
            all_passed = False
            continue
        click.echo(json.dumps(report))
        all_passed = all_passed and passed(report)
    sys.exit(0 if all_passed else 1)
