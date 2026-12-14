"""Inspect imports this module through the `inspect_ai` entry point, which registers the hook as `metr_signals/signals`."""

import os

from metr_signals.inspect.hook import SignalHooks

__all__ = ["SignalHooks"]

if os.environ.get("STARLING_BUS_ARN"):
    # Optional Hawk integration: only loaded in a job configured for Starling.
    from metr_signals import starling

    starling.install_hook()
