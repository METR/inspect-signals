# metr-signals

`metr-signals` implements the signals defined in [Event spec: every signal is a CloudEvent](https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit), and makes Inspect produce them.

## The signal type

[`src/metr_signals/signal.openapi.yaml`](src/metr_signals/signal.openapi.yaml) is the signal's schema: a CloudEvents 1.0 event with the spec's attributes. Generate a type from it in any language. `metr_signals.Signal` is the Python type: `just generate` writes its model from the schema, and `just lint` fails if the model is out of date.

- `Signal.to_json()` returns one line of strict JSON, and `Signal.from_json()` parses it. `encode_data` writes a number that JSON cannot represent as `{"$numberDouble": "NaN"}`, and `decode_data` reverses it.
- `Producer(source_prefix, job).signal(type, stream, time, data)` returns the next signal of the stream `<source_prefix>/<stream>`. Each stream is numbered from 1.

## Exporters

- `Exporter` is OpenTelemetry's exporter interface. `export(signals)` blocks until the destination answers and returns a `Failure` for each signal it did not write. `Failure.retriable` is True when sending the signal again could succeed.
- `open_exporter(address)` returns the exporter for an address. The only address so far is a local directory, given as a path or a `file://` URL. `DirectoryExporter` appends to one JSON Lines file per exporter, one line per signal.
- `read_signals(address)` returns a directory's signals, ordered by file name, then by line.

## Inspect's signals

`metr_signals.inspect.signals_from_log(path)` yields the signals of a finished `.eval` log. Every type is `org.metr.inspect.<name>.v1`. `metr_signals.inspect.produce` has a pydantic model for the `data` of each type that is not an Inspect event.

| `<name>` | `data` | Stream |
|---|---|---|
| an Inspect event's name (`tool`, `model`, `score`, …) | the event, as Inspect writes it; `originid` is Inspect's id for it | the sample's |
| `message`, `call_message` | one message of the conversation, or of a raw provider request, with its `index` | the sample's |
| `sample_attempt_start`, `sample_attempt_end` | the attempt number; the end adds the error and whether Inspect will retry | the sample's |
| `sample_end` | the finished sample without its events | the sample's |
| `task_start`, `task_end` | the eval spec and plan; the log's header | the task's |

Each conversation message is sent once. A `model` signal refers to its messages by index: its `input_refs` and `call.call_refs` are index ranges into the sample's `message` and `call_message` signals, as in an `.eval` file. The package needs the Inspect build in [METR/inspect_ai#60](https://github.com/METR/inspect_ai/pull/60).

## The hook

Installing the package registers an Inspect hook, `metr_signals/signals`. Set `METR_SIGNALS_TO` to a directory to turn it on. A run then writes the signals above to that directory as it goes.

- The hook writes a signal when Inspect records an event and again when the event completes. A tool call's first signal is written before the tool runs.
- Set `METR_SIGNALS_JOB` to the Hawk job the run belongs to. Every `source` then starts `/runner/<job>/<run>/` and every signal has `job`. Otherwise sources start `/inspect/<run>/`.
- The hook writes every attempt at a sample, and `log_from_signals` uses the last. When a sample's sandbox setup fails, Inspect starts no attempt, and the hook writes the sample's events when the sample ends.
- A killed run that starts again writes new streams under a new `source`. `log_from_signals` rebuilds the task's log from the signals of both runs.
- The hook logs the first failed write and the run continues. When the run ends, the hook logs how many signals were lost.
- Set `INSPECT_REQUIRED_HOOKS="metr_signals/signals"` to make an eval fail at startup if the hook is missing.
- `just demo` runs a scripted eval with the hook on, prints each signal as it is written, and compares the log rebuilt from the signals with Inspect's.

## Signals back to a log

`log_from_signals(signals)` rebuilds the log of one task. `logs_from_signals(signals)` rebuilds one log for each task that has ended. A log converted to signals and back has the same JSON as the log Inspect reads.

- An event has a signal for its first report and one for its completion. The rebuilt log keeps the position of the first and the `data` of the last.
- A sample's events come from its last attempt. A task's samples are, for each sample id and epoch, the sample that ended last across the task's attempts.
- `logs_from_signals` raises `ValueError` for a stream with a hole in `sequence`, and for a sample whose signals come from more than one stream.

`metr_signals.inspect.compare.compare_meaning(original, rebuilt)` returns the paths where two logs differ.

## The command

```
metr-signals check <log.eval> [<log.eval> ...]
metr-signals show [--follow] <directory>
```

- `check` converts each sample of a log to signals, to JSON lines, and back. It prints one line of JSON per log: counts, and the path of each field that differs. It exits 1 if a log cannot be read, or a sample differs or cannot be converted. A log from before Inspect 0.3.113 (July 2025) fails, because its events have no ids.
- `show` prints one line per signal, ordered by file name, then by line. With `--follow` it keeps printing as a run writes signals.

## Limits

- The only exporter writes to a local directory. An exporter for the Signal Stream, retries, moving large data to storage and holding a run are [PLT-1487](https://linear.app/metrevals/issue/PLT-1487).
- A failed write loses the signal ([PLT-1487](https://linear.app/metrevals/issue/PLT-1487)).
- Rebuilding a log holds every signal of the directory in memory. In the end-to-end runs, 163 MB of signals peaked at 7.6 GB ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- A stream that loses its last signals has no hole in `sequence`, so the loss is not detected ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- Inspect calls no end hook for a sample that finishes while its task is torn down after another sample's error. Inspect's log has that sample and the signals do not ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- Under bounded transcripts, a retried sample's `error_retries` can have `attachment://` references where Inspect's log has the text ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- An event recorded from another thread while the hook is writing is not delivered to the hook, because Inspect's guard against re-entry is per transcript ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- With `log_images` off, a text result that is a data URI differs from Inspect's log ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).
- `signals_from_log` reads `.eval` logs only.
- A literal `{"$numberDouble": "NaN"}` in data reads back as a number.

## Develop

```
uv sync
just lint
just typecheck
just test
just generate   # after changing the schema
```
