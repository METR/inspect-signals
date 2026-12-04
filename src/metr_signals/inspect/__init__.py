"""Convert between Inspect and signals. The brief: https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit"""

from metr_signals.inspect.check import check_log
from metr_signals.inspect.convert import log_from_signals, logs_from_signals, signals_from_log

__all__ = ["check_log", "log_from_signals", "logs_from_signals", "signals_from_log"]
