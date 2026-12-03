"""Signals: the type, and where they go. Importing this does not import Inspect."""

from metr_signals.signal import Producer, Signal, decode_data, encode_data

__all__ = ["Producer", "Signal", "decode_data", "encode_data"]
