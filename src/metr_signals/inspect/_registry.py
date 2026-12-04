"""Inspect imports this module through the `inspect_ai` entry point, which registers the hook as `metr_signals/signals`."""

from metr_signals.inspect.hook import SignalHooks

__all__ = ["SignalHooks"]
