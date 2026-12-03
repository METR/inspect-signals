"""Register the hook. Inspect imports this module through the `inspect_ai` entry point.

Inspect prefixes a hook's name with its package, so the hook is `metr_signals/signals`. Set
INSPECT_REQUIRED_HOOKS="metr_signals/signals" to make an eval fail at startup if the hook is missing.
"""

from inspect_ai.hooks import hooks

from metr_signals.inspect.hook import SignalHooks

hooks(name="signals", description="Write Inspect's events as signals when METR_SIGNALS_TO is set.")(SignalHooks)
