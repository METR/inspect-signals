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

## Develop

```
uv sync
just lint
just typecheck
just test
just generate   # after changing the schema
```
