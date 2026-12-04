# metr-signals

`metr-signals` implements the signals defined in [Event spec: every signal is a CloudEvent](https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit), and makes Inspect produce them. [The brief](https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit) describes the design. The brief's processor, offload and hold are not in this package: they come with the exporter for the Signal Stream ([PLT-1487](https://linear.app/metrevals/issue/PLT-1487)).

## Install

```
uv pip install "metr-signals @ git+https://github.com/METR/inspect-signals" \
  "inspect-ai @ git+https://github.com/METR/inspect_ai@67e16d86f8ab4673504dbc39c439cb7d677bdaa8"
```

The package needs an Inspect build with [METR/inspect_ai#60](https://github.com/METR/inspect_ai/pull/60). The second line installs that pull request's head, until a `hawk-pin` branch has it. With stock Inspect, `metr_signals.inspect` fails to import.

## The signal type

[`src/metr_signals/signal.openapi.yaml`](src/metr_signals/signal.openapi.yaml) is the signal's schema: a CloudEvents 1.0 event with the spec's attributes. Generate a type from it in any language. `metr_signals.Signal` is the Python type: `just generate` writes its model from the schema, and `just lint` fails if the model is out of date.

- `Signal.to_json()` returns one line of strict JSON in ASCII, and `Signal.from_json()` parses it. On the line, a number that JSON cannot represent is `{"$numberDouble": "NaN"}`; in memory it is the float. An attribute the schema does not name is kept.
- `Producer(source_prefix, job).signal(type, stream, time, data)` returns the next signal of the stream `<source_prefix>/<stream>`. Each stream is numbered from 1.

## Exporters

- `Exporter` follows OpenTelemetry's [`SpanExporter`](https://opentelemetry.io/docs/specs/otel/trace/sdk/#span-exporter): `export` and `shutdown`. Unlike it, `export(signals)` returns a `Failure` for each signal it did not write. `Failure.retriable` is True when writing the signal again could succeed.
- `open_exporter(address)` returns the exporter for an address. The only address so far is a directory path. `DirectoryExporter` appends to one JSON Lines file per exporter, one line per signal.
- `read_signals(address)` returns a directory's signals, ordered by file name, then by line.

## Inspect's signals

`metr_signals.inspect.signals_from_log(path)` yields the signals of a finished `.eval` log. Every type is `org.metr.inspect.<name>.v1`. For the start and end types, `data` is the fields of what Inspect passes the hook of that name (`inspect_ai.hooks.TaskStart` and so on).

| `<name>` | `data` | Stream |
|---|---|---|
| an Inspect event's name (`tool`, `model`, `score`, …) | the event, as Inspect writes it; `originid` is Inspect's id for it | the sample's |
| `message`, `call_message` | one message of the conversation, or of a raw provider request, with its `index` | the sample's |
| `sample_end` | the finished sample without its events | the sample's |
| `task_start`, `task_end` | the eval spec and plan; the log's header | the task's |

- Each conversation message is written once: a `model` signal refers to its messages by index, and its `input_refs` and `call.call_refs` are index ranges into the sample's `message` and `call_message` signals, as in an `.eval` file.
- `dataschema` is `urn:metr:inspect:<version>`, the Inspect version that wrote `data`. The `v1` in `type` changes only when a consumer would break.
- Order a stream by `sequence`, not `time`. A signal carries its event's own timestamp, and Inspect sets a model event's timestamp again when the call completes.
- A converted log's sources start `/log/<eval id>/`.

## Signals back to a log

`log_from_signals(signals)` rebuilds the log of one task. `logs_from_signals(signals)` rebuilds one log for each task that has ended. A log converted to signals and back has the same JSON as the log Inspect reads, apart from the cases under Limits.

- `logs_from_signals` raises `ValueError` for a stream with a hole in `sequence`.

`metr_signals.inspect.compare.compare_logs(original, rebuilt)` returns the paths where two logs differ.

## The command

```
metr-signals check <log.eval> [<log.eval> ...]
```

`check` converts each sample of a log to signals, to JSON lines, and back. It prints one line of JSON per log: counts, and the path of each field that differs. The paths include the keys of a log's `metadata` and `store`, and no values. It exits 1 if a log cannot be read, or a sample or the header differs or cannot be converted. A log from before Inspect 0.3.113 (July 2025) fails, because its events have no ids.

## Limits

- The only exporter writes to a local directory. An exporter for the Signal Stream, retries, moving large data to storage and holding a run are [PLT-1487](https://linear.app/metrevals/issue/PLT-1487). Until then a failed write loses the signal.
- Rebuilding a log holds every signal of the directory in memory. In the end-to-end runs, 163 MB of signals peaked at 7.6 GB ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- A stream that loses its last signals has no hole in `sequence`, so the loss is not detected ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- `signals_from_log` reads `.eval` logs only.
- NaN or an infinity in a sample's or a message's `metadata` is written as null in the `sample_init` event and in `message` signals; `sample_end` keeps it ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- A tool call whose arguments are exactly `{"$numberDouble": "NaN"}` reads back as a number, and the log then fails to rebuild ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).

## Develop

```
uv sync
just lint
just typecheck
just test
just generate   # after changing the schema
```
