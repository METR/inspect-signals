"""Imported by Inspect through the `inspect_ai` entry point; registers the hook.

Inspect prefixes a hook's registry name with its package, so this one is `metr_signals/signals`.
To make an eval fail at startup when the hook is missing, set
INSPECT_REQUIRED_HOOKS="metr_signals/signals".
"""

from inspect_ai.hooks import hooks

from metr_signals.inspect.hook import SignalHooks

hooks(name="signals", description="Publishes Inspect events as signals (on when METR_SIGNALS_TO is set).")(SignalHooks)
