# metr-signals

Signals as METR's event spec defines them ([Event spec: every signal is a CloudEvent](https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit)), and Inspect as a producer of them.

## The signal type

The signal's schema is [`src/metr_signals/signal.openapi.yaml`](src/metr_signals/signal.openapi.yaml): a CloudEvents 1.0 event, the spec's attributes around `data` in its source's own format. A producer or consumer in any language generates its type from that file. `metr_signals.Signal` is the Python one; `just generate` writes its model, and `just lint` fails if the two differ.

- `Signal.to_json()` and `Signal.from_json()` are the spec's form over HTTP: one line of strict JSON. A number JSON cannot hold is written `{"$numberDouble": "NaN"}` (`encode_data`, and `decode_data` to turn it back).
- `Producer(source_start, job)` mints signals. `producer.signal(type, stream, time, data)` is the next signal of the stream `<source_start>/<stream>`, numbered from 1.

## Where signals go

- `Exporter` is OpenTelemetry's interface of that name. `export(signals)` blocks until the destination has answered, and returns a `Failure` for each signal the destination does not have: `retriable` when sending it again could work, a refusal otherwise.
- `open_exporter(address)` is the exporter for an address. The only kind so far is a local directory, as a path or a `file://` URL: `DirectoryExporter` appends to a JSON Lines file there, a line per signal and a file per exporter.
- `read_signals(address)` is a directory's signals: files in the order their exporters started, a file's lines in order.

## Inspect's signals

`metr_signals.inspect.signals_from_log(path)` is a finished `.eval` log as signals. Every type is `org.metr.inspect.<name>.v1`, and `data` is Inspect's own JSON for the object.

| `<name>` | `data` | Stream |
|---|---|---|
| an Inspect event's name (`tool`, `model`, `score`, …) | the event; `originid` is Inspect's id for it | the sample's |
| `message`, `call_message` | one message of the conversation, or of a raw request to the provider, with its `index` | the sample's |
| `sample_attempt_start`, `sample_attempt_end` | the attempt number; at its end the error and whether Inspect will retry | the sample's |
| `sample_end` | the finished sample without its events | the sample's |
| `task_start`, `task_end` | the eval spec and plan; the log's header | the task's |

A model event does not repeat the conversation: each message is sent once, and the event's `input_refs` and `call.call_refs` are index ranges into the sample's `message` and `call_message` signals, as in an `.eval` file. It needs the Inspect build in [METR/inspect_ai#60](https://github.com/METR/inspect_ai/pull/60).

## The hook

Installing the package registers an Inspect hook, `metr_signals/signals`. It is off until `METR_SIGNALS_TO` names a directory. Then a run writes the signals above as it goes, through that directory's exporter.

- **When.** A signal is written when Inspect records an event, in progress or not, and again when the event completes. A tool call's first signal is in the file before the tool has run.
- **`METR_SIGNALS_JOB`** is the Hawk job the run belongs to. With it every `source` starts `/runner/<job>/<run>/` and every signal carries `job`; without it sources start `/inspect/<run>/`.
- **Attempts.** Each attempt at a sample is written whole, and `log_from_signals` takes the last. A sample that ends with no attempt, because its sandbox's setup failed, is written when it ends.
- **A run that is killed** leaves its streams where they stopped. Started again it is a new producer, and the task's log is rebuilt from both runs' signals.
- **A write that fails does not change the run.** The first failure is logged, and when the run ends, how many signals it lost. An address there is no exporter for is logged once and nothing is written.
- **To require it**, set `INSPECT_REQUIRED_HOOKS="metr_signals/signals"`: an eval then fails at startup if the hook is missing.
- **`just demo`** runs a small scripted eval with the hook on, prints each signal as it is written, and compares a log rebuilt from the signals with Inspect's.

## Signals back to a log

`log_from_signals(signals)` rebuilds the log of the task the signals are about, and `logs_from_signals` one log for each task that has ended. A log turned into signals and back holds the same JSON as Inspect's own read and rewrite of it.

- An event is written when it is recorded and again when it completes. The rebuilt log keeps the place of the first signal and the `data` of the last.
- A sample's events are those of its last attempt. A task's samples are, for each sample id and epoch, the last that ended across the task's attempts.
- A stream with a hole in `sequence` is refused, and so is a sample whose signals come from more than one stream. A stream that lost only its last signals has no hole: that cannot be seen from the signals, and a sample whose `sample_end` was lost is left out of the log.

`metr_signals.inspect.compare.compare_meaning` lists where two logs differ as Inspect reads them.

## The command

```
metr-signals check <log.eval> [<log.eval> ...]
metr-signals show [--follow] <directory>
```

- `check` puts each sample of a log through signals, their JSON form, and back, and prints one line of JSON per log: counts, and the path of every field that differs. It prints no value from a log. It exits 1 if any sample differs or cannot be converted. A log from before Inspect 0.3.113 (July 2025) has events without ids and fails.
- `show` prints a line per signal in the order written; with `--follow` it keeps printing as a run writes them.

## Limits

- A stream's lost tail cannot be seen from its signals.
- Inspect calls no end hook for a sample that finishes while its task is being torn down after another sample's error. That sample is in Inspect's log and not in the signals.
- Under bounded transcripts, a retried sample's `error_retries` can come back with `attachment://` references where Inspect's log has the text.
- An event recorded from another thread while the subscriber is running is not delivered: Inspect's guard against re-entry is per transcript.
- With `log_images` off, a text result that is a data URI differs from Inspect's log.
- Only `.eval` logs are converted.
- A literal `{"$numberDouble": "NaN"}` in data reads back as a number.

## Develop

```
uv sync
just lint
just typecheck
just test
just generate   # after changing the schema
```
