# metr-signals

`metr-signals` implements the signals defined in [Event spec: every signal is a CloudEvent](https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit), and makes Inspect produce them. [The brief](https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit) describes the design. The brief's processor, offload and hold are not in this package: they come with the exporter for the Signal Stream ([PLT-1487](https://linear.app/metrevals/issue/PLT-1487)).

## The signal type

[`src/metr_signals/signal.openapi.yaml`](src/metr_signals/signal.openapi.yaml) is the signal's schema: a CloudEvents 1.0 event with the spec's attributes. Generate a type from it in any language. `metr_signals.Signal` is the Python type: `just generate` writes its model from the schema, and `just lint` fails if the model is out of date.

- `Signal.to_json()` returns one line of strict JSON in ASCII, and `Signal.from_json()` parses it. On the line, a number that JSON cannot represent is `{"$numberDouble": "NaN"}`; in memory it is the float. An attribute the schema does not name is kept.
- `Producer(source_prefix, job).signal(type, stream, time, data)` returns the next signal of the stream `<source_prefix>/<stream>`. Each stream is numbered from 1.

## Exporters

- `Exporter` follows OpenTelemetry's [`SpanExporter`](https://opentelemetry.io/docs/specs/otel/trace/sdk/#span-exporter): `export` and `shutdown`. Unlike it, `export(signals)` returns a `Failure` for each signal it did not write. `Failure.retriable` is True when writing the signal again could succeed.
- `open_exporter(address)` returns the exporter for an address. The only address so far is a directory path. `DirectoryExporter` appends to one JSON Lines file per exporter, one line per signal.
- `read_signals(address)` returns a directory's signals, ordered by file name, then by line.

## Limits

- The only exporter writes to a local directory. An exporter for the Signal Stream, retries, moving large data to storage and holding a run are [PLT-1487](https://linear.app/metrevals/issue/PLT-1487). Until then a failed write loses the signal.
- A tool call whose arguments are exactly `{"$numberDouble": "NaN"}` reads back as a number, and the log then fails to rebuild ([PLT-1488](https://linear.app/metrevals/issue/PLT-1488)).

## Develop

```
uv sync
just lint
just typecheck
just test
just generate   # after changing the schema
```
