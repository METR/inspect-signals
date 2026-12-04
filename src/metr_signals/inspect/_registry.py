"""Register the hook as `metr_signals/signals`. Inspect imports this module through the `inspect_ai` entry point."""

from inspect_ai.hooks import hooks

from metr_signals.inspect.hook import SignalHooks

hooks(name="signals", description="Write Inspect's events as signals when METR_SIGNALS_TO is set.")(SignalHooks)
