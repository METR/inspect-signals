"""From an address to a writer: Go's net.Dial, and the usual stack on top of it."""

from __future__ import annotations

from pathlib import Path

from signals_io.core import Blobs, Limited, Reader, Writer
from signals_io.transports import (
    DirBlobs,
    DirReader,
    EventBridgeWriter,
    FileWriter,
    HttpWriter,
    S3Blobs,
    S3ObjectWriter,
    S3Reader,
)
from signals_io.wrap import Buffered, Offload

OFFLOAD_OVER = 256_000


def _s3_parts(address: str) -> tuple[str, str]:
    bucket, _, prefix = address.removeprefix("s3://").partition("/")
    return bucket, prefix


def dial(address: str, profile: str | None = None) -> Writer:
    """The bare writer for an address. Each `write` goes straight to the destination."""
    if address.startswith("s3://"):
        return S3ObjectWriter(*_s3_parts(address), profile=profile)
    if address.startswith("arn:") and ":event-busv2/" in address:
        return EventBridgeWriter(address, profile=profile)
    if address.startswith(("http://", "https://")):
        return HttpWriter(address)
    return FileWriter(Path(address.removeprefix("file://")))


def dial_blobs(address: str, profile: str | None = None) -> Blobs:
    if address.startswith("s3://"):
        return S3Blobs(*_s3_parts(address), profile=profile)
    return DirBlobs(Path(address.removeprefix("file://")))


def dial_reader(address: str, profile: str | None = None) -> Reader:
    if address.startswith("s3://"):
        return S3Reader(*_s3_parts(address), profile=profile)
    return DirReader(Path(address.removeprefix("file://")))


def open_writer(
    address: str,
    *,
    blobs: str | None = None,
    buffered: bool = True,
    max_age: float | None = None,
    profile: str | None = None,
    offload_over: int = OFFLOAD_OVER,
) -> Writer:
    """`dial`, plus what that destination needs in front of it.

    A local file needs nothing. S3 needs a buffer, because each write is an object. A writer
    with a size limit needs `Offload` (and so a place for the bodies, `blobs`), and a buffer
    so that one request carries many signals.
    """
    writer = dial(address, profile)
    if isinstance(writer, Limited):
        if blobs is None:
            raise ValueError(f"{address} has a size limit, so it needs somewhere to put large bodies")
        writer = Offload(writer, dial_blobs(blobs, profile), min(offload_over, writer.max_signal_bytes))
    elif blobs is not None:
        # No limit of its own, but the caller asked for large bodies to go elsewhere anyway.
        writer = Offload(writer, dial_blobs(blobs, profile), offload_over)
    if isinstance(writer, FileWriter) or not buffered:
        return writer
    if address.startswith("s3://"):
        return Buffered(writer, max_signals=50_000, max_bytes=32_000_000, max_age=60.0 if max_age is None else max_age)
    return Buffered(writer, max_signals=100, max_bytes=900_000, max_age=0.2 if max_age is None else max_age)
