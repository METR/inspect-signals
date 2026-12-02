"""Inspect as a publisher of signals: the hook, and the converter between logs and signals."""

from metr_signals.inspect.check import check_log
from metr_signals.inspect.convert import log_from_signals, logs_from_signals, signals_from_log

__all__ = ["check_log", "log_from_signals", "logs_from_signals", "signals_from_log"]
