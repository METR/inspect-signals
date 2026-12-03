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

Installing the package registers an Inspect hook, `metr_signals/signals`. It is off until `METR_SIGNALS_TO` names a directory. Then a run writes the signals above as it goes, through that directory's exporter.

- **When.** A signal is written when Inspect records an event, in progress or not, and again when the event completes. A tool call's first signal is in the file before the tool has run.
- **`METR_SIGNALS_JOB`** is the Hawk job the run belongs to. With it every `source` starts `/runner/<job>/<run>/` and every signal carries `job`; without it sources start `/inspect/<run>/`.
- **A write that fails does not change the run.** The first failure is logged, and when the run ends, how many signals it lost. An address there is no exporter for is logged once and nothing is written.
- **To require it**, set `INSPECT_REQUIRED_HOOKS="metr_signals/signals"`: an eval then fails at startup if the hook is missing.
- **`just demo`** runs a small scripted eval with the hook on, prints each signal as it is written, and compares a log rebuilt from the signals with Inspect's.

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

## Develop

```
uv sync
just lint
just typecheck
just test
just generate   # after changing the schema
```
