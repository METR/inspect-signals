# metr-signals

`metr-signals` implements the signals defined in [Event spec: every signal is a CloudEvent](https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit), and makes Inspect produce them.

## The signal type

[`src/metr_signals/signal.openapi.yaml`](src/metr_signals/signal.openapi.yaml) is the signal's schema: a CloudEvents 1.0 event with the spec's attributes. Generate a type from it in any language. `metr_signals.Signal` is the Python type: `just generate` writes its model from the schema, and `just lint` fails if the model is out of date.

- `Signal.to_json()` returns one line of strict JSON, and `Signal.from_json()` parses it. `encode_data` writes a number that JSON cannot represent as `{"$numberDouble": "NaN"}`, and `decode_data` reverses it.
- `Producer(source_prefix, job).signal(type, stream, time, data)` returns the next signal of the stream `<source_prefix>/<stream>`. Each stream is numbered from 1.

## Where signals go

- `Exporter` is OpenTelemetry's interface of that name. `export(signals)` blocks until the destination has answered, and returns a `Failure` for each signal the destination does not have: `retriable` when sending it again could work, a refusal otherwise.
- `open_exporter(address)` is the exporter for an address. The only kind so far is a local directory, as a path or a `file://` URL: `DirectoryExporter` appends to a JSON Lines file there, a line per signal and a file per exporter.
- `read_signals(address)` is a directory's signals: files in the order their exporters started, a file's lines in order.

## Develop

```
uv sync
just lint
just typecheck
just test
just generate   # after changing the schema
```
