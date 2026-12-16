# metr-signals

`metr-signals` implements the signals defined in [Event spec: every signal is a CloudEvent](https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit), and makes Inspect produce them. [The brief](https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit) describes the design. The brief's processor, offload and hold are not in this package: they come with the exporter for the Signal Stream ([PLT-1487](https://linear.app/metrevals/issue/PLT-1487)).

## Install

```
uv pip install "metr-signals @ git+https://github.com/METR/inspect-signals" \
  "inspect-ai @ git+https://github.com/METR/inspect_ai@67e16d86f8ab4673504dbc39c439cb7d677bdaa8"
```

The package needs Inspect 0.3.292 or later. The second line installs METR's fork at the head of [METR/inspect_ai#60](https://github.com/METR/inspect_ai/pull/60), which exports the names the package uses; leave it out to use a release of Inspect, where the package reads the same objects from Inspect's private modules ([`_inspect_names.py`](src/metr_signals/inspect/_inspect_names.py)).

## The signal type

[`src/metr_signals/signal.openapi.yaml`](src/metr_signals/signal.openapi.yaml) is the signal's schema: a CloudEvents 1.0 event with the spec's attributes. Generate a type from it in any language. `metr_signals.Signal` is the Python type: `just generate` writes its model from the schema, and `just lint` fails if the model is out of date.

- `Signal.to_json()` returns one line of strict JSON in ASCII, and `Signal.from_json()` parses it. On the line, a number that JSON cannot represent is `{"$numberDouble": "NaN"}`; in memory it is the float. An attribute the schema does not name is kept.
- `Producer(source_prefix, job).signal(type, stream, time, data)` returns the next signal of the stream `<source_prefix>/<stream>`. Each stream is numbered from 1.

## Exporters

- `Exporter` follows OpenTelemetry's [`SpanExporter`](https://opentelemetry.io/docs/specs/otel/trace/sdk/#span-exporter): `export` and `shutdown`. Unlike it, `export(signals)` returns a `Failure` for each signal it did not write. `Failure.retriable` is True when writing the signal again could succeed.
- `open_exporter(address)` returns the exporter for an address. The only address so far is a directory path. `DirectoryExporter` appends to one JSON Lines file per exporter, one line per signal.
- `read_signals(address)` returns a directory's signals, ordered by file name, then by line.

## Inspect's signals

`metr_signals.inspect.signals_from_log(path)` yields the signals of a finished `.eval` log. The hook below writes the same signals while a run is going. Every type is `org.metr.inspect.<name>.v1`. For the start and end types, `data` is the fields of what Inspect passes the hook of that name (`inspect_ai.hooks.TaskStart` and so on).

| `<name>` | `data` | Stream |
|---|---|---|
| an Inspect event's name (`tool`, `model`, `score`, …) | the event, as Inspect writes it; `originid` is Inspect's id for it | the sample's |
| `message`, `call_message` | one message of the conversation, or of a raw provider request, with its `index` | the sample's |
| `sample_attempt_start`, `sample_attempt_end` (the hook only) | the sample's summary and the attempt number; the end adds the error and whether Inspect will retry | the sample's |
| `sample_end` | the finished sample without its events | the sample's |
| `task_start`, `task_end` | the eval spec and plan; the log's header | the task's |

- Each conversation message is written once: a `model` signal refers to its messages by index, and its `input_refs` and `call.call_refs` are index ranges into the sample's `message` and `call_message` signals, as in an `.eval` file.
- `dataschema` is `urn:metr:inspect:<version>`, the Inspect version that wrote `data`. The `v1` in `type` changes only when a consumer would break.
- Order a stream by `sequence`, not `time`. A signal carries its event's own timestamp, and Inspect sets a model event's timestamp again when the call completes.
- A converted log's sources start `/log/<eval id>/`.

## The hook

Installing the package registers an Inspect hook, `metr_signals/signals`. Set `METR_SIGNALS_TO` to a directory to turn it on. A run then writes the signals above to that directory as it goes.

- The hook writes a signal when Inspect records an event and again when the event completes. A tool call's first signal is written before the tool runs. A model call has three signals: in progress, its output, and its output again with the call's timings.
- Set `METR_SIGNALS_JOB` to the Hawk job the run belongs to. Every `source` then starts `/runner/<job>/<run>/` and every signal has `job`. Otherwise sources start `/inspect/<run>/`.
- The hook writes every attempt at a sample, and `log_from_signals` uses the last. A later attempt writes its own messages, and the indexes run on across the sample's attempts. When a sample's sandbox setup fails, Inspect starts no attempt, and the hook writes the sample's events when the sample ends.
- A killed run that starts again writes new streams under a new `source`, and `log_from_signals` rebuilds the task's log from the signals of both runs, except a sample the kill caught between Inspect's log and its end hook (see Limits).
- The hook logs the first failed write and the run continues. When the run ends, the hook logs how many signals were lost.
- Signals hold what the log holds: model input and output, tool arguments and results. Protect the directory as you protect the log. Signals are written whether or not `log_samples` is on.
- Set `INSPECT_REQUIRED_HOOKS="metr_signals/signals"` to make an eval fail at startup if the hook is missing.

## Signals back to a log

`log_from_signals(signals)` rebuilds the log of one task. `logs_from_signals(signals)` rebuilds one log for each task that has ended. A log converted to signals and back has the same JSON as the log Inspect reads, apart from the cases under Limits.

- An event keeps the position of its first signal and the `data` of its last.
- A sample's events come from its last attempt. When `eval_set()` runs a task again, the task's samples are, for each sample id and epoch, the sample that ended last.
- `logs_from_signals` raises `ValueError` for a stream with a hole in `sequence`.

`metr_signals.inspect.compare.compare_logs(original, rebuilt)` returns the paths where two logs differ.

## The command

```
metr-signals check <log.eval> [<log.eval> ...]
```

`check` converts each sample of a log to signals, to JSON lines, and back. It prints one line of JSON per log: counts, and the path of each field that differs. The paths include the keys of a log's `metadata` and `store`, and no values. It exits 1 if a log cannot be read, or a sample or the header differs or cannot be converted. A log from before Inspect 0.3.113 (July 2025) fails, because its events have no ids.

## Limits

- In a Hawk job configured with `STARLING_BUS_ARN`, the package registers its Starling exporter automatically. It uses Hawk's publisher for ordered sends, bounded retries and S3 offload; `log_images` applies before export. The package stays private and is installed through the job's authenticated package installer. Outside Hawk, the directory exporter uses `METR_SIGNALS_TO` as before. Holding a run after delivery fails remains [PLT-1487](https://linear.app/metrevals/issue/PLT-1487).
- Rebuilding a log holds every signal of the directory in memory. In the end-to-end runs, 163 MB of signals peaked at 7.6 GB ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- A stream can lose its last signals without a gap in `sequence` ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)). Killing a run between Inspect logging a sample and calling its end hook loses `sample_end`. Two of the first five kill-and-restart tests lost one sample each. All ten later runs rebuilt completely.
- An event still in progress when its attempt ends keeps the `data` of its first signal ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- Inspect calls no end hook for a sample that finishes while its task is torn down after another sample's error. Inspect's log has that sample and the signals do not ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- Under bounded transcripts, a retried sample's `error_retries` can have `attachment://` references where Inspect's log has the text ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- An event recorded from another thread while the hook is writing is not delivered to the hook, because Inspect's guard against re-entry is per transcript ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- With `log_images` off, a text result that is a data URI differs from Inspect's log ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- `signals_from_log` reads `.eval` logs only. With `log_format="json"`, the hook's `task_end` has no `reductions`, so the rebuilt log lacks them ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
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
