"""The `metr-signals` command. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import click

from metr_signals.inspect.check import INPUT_ERRORS, check_log, reason


@click.group()
def main() -> None:
    """Check that logs survive conversion to signals."""


@main.command()
@click.argument("logs", nargs=-1, required=True)
def check(logs: tuple[str, ...]) -> None:
    """Convert each .eval log in LOGS to signals and back, and print what differs, one JSON line per log.

    Exit 1 if a log cannot be read, or a sample or the header differs or cannot be converted.
    """
    all_passed = True
    for path in logs:
        try:
            report = check_log(path)
        except INPUT_ERRORS as error:
            click.echo(json.dumps({"file": Path(path).name, "error": reason(error)}))
            all_passed = False
            continue
        click.echo(report.model_dump_json())
        all_passed = all_passed and report.passed
    sys.exit(0 if all_passed else 1)
