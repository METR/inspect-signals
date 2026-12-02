"""The writers that reach a destination, the encoders they use, and the readers that mirror them."""

from __future__ import annotations

import asyncio
import datetime
import hashlib
import json
import time
import uuid
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

import boto3
import httpx
from botocore.exceptions import BotoCoreError, ClientError

from signals_io.core import Blobs, Reader, Signal, SignalsNotWritten, body_bytes, size_of

# ---------------------------------------------------------------- encoders


def jsonl(signals: Sequence[Signal]) -> bytes:
    """One CloudEvents JSON object per line: what a file or an S3 object holds."""
    return b"".join(json.dumps(s, separators=(",", ":"), ensure_ascii=False).encode() + b"\n" for s in signals)


def from_jsonl(body: bytes) -> list[Signal]:
    return [json.loads(line) for line in body.splitlines() if line]


def eventbridge_entry(signal: Signal) -> dict[str, Any]:
    """One PutRawEvents entry: every key but `data` is Metadata, `data` is Data.

    The bus checks that an `application/json` body is strict JSON. A body holding NaN or
    Infinity is not (Python writes them bare), so it goes as `application/octet-stream`,
    which the bus carries unread.
    """
    metadata = {k: str(v) for k, v in signal.items() if k != "data"}
    content_type = "application/json"
    try:
        data = json.dumps(signal.get("data"), separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    except ValueError:
        data = body_bytes(signal)
        content_type = "application/octet-stream"
    return {
        "Data": data,
        "Metadata": metadata,
        "SystemMetadata": {
            "ContentType": content_type,
            "EventGroupId": signal["source"],
            "DeduplicationId": signal["id"],
        },
    }


# What the bus will never take however often it is sent.
NEVER = {"ValidationError", "InvalidInputException", "AccessDeniedException", "ParamValidationError", "ResourceNotFoundException"}


def _part_name(writer_id: str, number: int) -> str:
    stamp = datetime.datetime.now(datetime.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
    return f"{stamp}-{writer_id}-{number:06d}.jsonl"


# ---------------------------------------------------------------- local files


class FileWriter:
    """Appends lines to one file per writer in `directory`. "Has" = the operating system has the bytes."""

    def __init__(self, directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        self.path = directory / _part_name(uuid.uuid4().hex[:8], 0)
        self._file = self.path.open("ab", buffering=0)

    async def write(self, signals: Sequence[Signal]) -> None:
        try:
            self._file.write(jsonl(signals))
        except OSError as error:
            raise SignalsNotWritten(signals, str(error)) from error

    async def close(self) -> None:
        self._file.close()


class DirReader:
    def __init__(self, directory: Path) -> None:
        self.directory = directory

    async def read(self) -> AsyncIterator[Signal]:
        for path in sorted(self.directory.glob("*.jsonl")):
            for signal in from_jsonl(path.read_bytes()):
                yield signal


# ---------------------------------------------------------------- S3


def _s3(profile: str | None) -> Any:
    return boto3.Session(profile_name=profile).client("s3")


class S3ObjectWriter:
    """One immutable object per `write`. "Has" = PutObject returned. Put a Buffered in front of it.

    Keys sort in write order: UTC time, then this writer's id, then its own count.
    """

    def __init__(self, bucket: str, prefix: str, profile: str | None = None) -> None:
        self.bucket, self.prefix = bucket, prefix.strip("/")
        self._client = _s3(profile)
        self._id = uuid.uuid4().hex[:8]
        self._count = 0
        self.put_seconds: list[float] = []

    async def write(self, signals: Sequence[Signal]) -> None:
        key = f"{self.prefix}/{_part_name(self._id, self._count)}"
        self._count += 1
        started = time.monotonic()
        try:
            await asyncio.to_thread(self._client.put_object, Bucket=self.bucket, Key=key, Body=jsonl(signals))
        except (ClientError, BotoCoreError) as error:
            raise SignalsNotWritten(signals, str(error)) from error
        self.put_seconds.append(time.monotonic() - started)


class S3Reader:
    def __init__(self, bucket: str, prefix: str, profile: str | None = None) -> None:
        self.bucket, self.prefix = bucket, prefix.strip("/") + "/"
        self._client = _s3(profile)

    def keys(self) -> list[str]:
        pages = self._client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=self.prefix)
        return sorted(o["Key"] for page in pages for o in page.get("Contents", []) if o["Key"].endswith(".jsonl"))

    async def read(self) -> AsyncIterator[Signal]:
        for key in await asyncio.to_thread(self.keys):
            body = await asyncio.to_thread(lambda k=key: self._client.get_object(Bucket=self.bucket, Key=k)["Body"].read())
            for signal in from_jsonl(body):
                yield signal


class S3Blobs:
    """Bodies too big for a writer, stored under their own SHA-256."""

    def __init__(self, bucket: str, prefix: str, profile: str | None = None) -> None:
        self.bucket, self.prefix = bucket, prefix.strip("/")
        self._client = _s3(profile)

    async def put(self, sha256: str, body: bytes) -> str:
        key = f"{self.prefix}/{sha256}"
        await asyncio.to_thread(self._client.put_object, Bucket=self.bucket, Key=key, Body=body)
        return f"s3://{self.bucket}/{key}"

    async def get(self, url: str) -> bytes:
        bucket, _, key = url.removeprefix("s3://").partition("/")
        return await asyncio.to_thread(lambda: self._client.get_object(Bucket=bucket, Key=key)["Body"].read())


class DirBlobs:
    def __init__(self, directory: Path) -> None:
        self.directory = directory
        directory.mkdir(parents=True, exist_ok=True)

    async def put(self, sha256: str, body: bytes) -> str:
        (self.directory / sha256).write_bytes(body)
        return (self.directory / sha256).as_uri()

    async def get(self, url: str) -> bytes:
        return Path(url.removeprefix("file://")).read_bytes()


class Inflate:
    """A Reader over a Reader: fetches the body of any signal that carries `dataref`, and checks it."""

    def __init__(self, inner: Reader, blobs: Blobs) -> None:
        self.inner, self.blobs = inner, blobs

    async def read(self) -> AsyncIterator[Signal]:
        async for signal in self.inner.read():
            if "dataref" in signal:
                body = await self.blobs.get(signal["dataref"])
                if hashlib.sha256(body).hexdigest() != signal["datasha256"]:
                    raise ValueError(f"body of {signal['id']} does not match its datasha256")
                signal = {k: v for k, v in signal.items() if k not in ("dataref", "datasha256")} | {"data": json.loads(body)}
            yield signal


# ---------------------------------------------------------------- EventBridge


class EventBridgeWriter:
    """PutRawEvents. "Has" = the bus answered PUBLISHED or DEDUPLICATED for the entry.

    One request carries at most 100 entries and 1 MB in total, so a `write` may be several
    requests, sent one after another to keep each source's order. Entries the bus refuses are
    sent again `attempts` times, then reported in `SignalsNotWritten`.
    """

    max_signal_bytes = 1_000_000
    max_request_bytes = 1_000_000
    max_request_entries = 100

    def __init__(self, bus_arn: str, profile: str | None = None, attempts: int = 3) -> None:
        self.bus_arn, self.attempts = bus_arn, attempts
        region = bus_arn.split(":")[3]
        self._client = boto3.Session(profile_name=profile, region_name=region).client("eventbridgev2")
        self.requests = 0
        self.request_seconds: list[float] = []
        self.refusals: dict[str, int] = {}
        self.codes: dict[str, int] = {}
        self.messages: dict[str, str] = {}

    def _requests(self, signals: Sequence[Signal]) -> list[list[Signal]]:
        out: list[list[Signal]] = [[]]
        size = 0
        for signal in signals:
            this = size_of(signal) + len(signal["source"]) + len(signal["id"]) + 32
            if out[-1] and (len(out[-1]) >= self.max_request_entries or size + this > self.max_request_bytes):
                out.append([])
                size = 0
            out[-1].append(signal)
            size += this
        return out

    async def _put(self, signals: Sequence[Signal]) -> tuple[list[Signal], list[Signal]]:
        """Send one request; return (signals worth sending again, signals the bus will never take)."""
        started = time.monotonic()
        self.requests += 1
        try:
            response = await asyncio.to_thread(
                self._client.put_raw_events, EventBusArn=self.bus_arn, Entries=[eventbridge_entry(s) for s in signals]
            )
        except (ClientError, BotoCoreError) as error:
            code = error.response["Error"]["Code"] if isinstance(error, ClientError) else type(error).__name__
            self.refusals[code] = self.refusals.get(code, 0) + 1
            self.messages.setdefault(code, str(error)[:200])
            return ([], list(signals)) if code in NEVER else (list(signals), [])
        finally:
            self.request_seconds.append(time.monotonic() - started)
        again, never = [], []
        for signal, entry in zip(signals, response["Entries"]):
            code = entry.get("SuccessCode") or entry.get("ErrorCode", "unknown")
            self.codes[code] = self.codes.get(code, 0) + 1
            if "SuccessCode" not in entry:
                (never if code in NEVER else again).append(signal)
                self.messages.setdefault(f"{code} [{signal['type']}]", entry.get("ErrorMessage", ""))
        return again, never

    async def write(self, signals: Sequence[Signal]) -> None:
        never = [s for s in signals if size_of(s) > self.max_signal_bytes]
        fits = [s for s in signals if size_of(s) <= self.max_signal_bytes]
        if never:
            self.messages.setdefault("too big", f"over {self.max_signal_bytes} bytes; put Offload in front of this writer")
        requests = self._requests(fits) if fits else []
        for index, request in enumerate(requests):
            left: list[Signal] = list(request)
            for attempt in range(self.attempts):
                left, refused = await self._put(left)
                never += refused
                if not left:
                    break
                await asyncio.sleep(0.2 * 2**attempt)
            if left:
                after = [s for later in requests[index + 1 :] for s in later]
                raise SignalsNotWritten([*left, *after], f"bus did not take {len(left)} entr(ies): {self.refusals or self.codes}", never)
        if never:
            raise SignalsNotWritten([], f"bus will not take {len(never)} signal(s): {self.messages}", never)


# ---------------------------------------------------------------- HTTP


class HttpWriter:
    """POSTs a CloudEvents batch (a JSON array). "Has" = the server answered 2xx."""

    def __init__(self, url: str, headers: dict[str, str] | None = None) -> None:
        self.url = url
        self._client = httpx.AsyncClient(headers=headers, timeout=30)

    async def write(self, signals: Sequence[Signal]) -> None:
        try:
            response = await self._client.post(
                self.url,
                content=json.dumps(list(signals)).encode(),
                headers={"content-type": "application/cloudevents-batch+json"},
            )
            response.raise_for_status()
        except httpx.HTTPError as error:
            raise SignalsNotWritten(signals, str(error)) from error

    async def close(self) -> None:
        await self._client.aclose()
