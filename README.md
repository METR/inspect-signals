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

## Develop

```
uv sync
just lint
just typecheck
just test
just generate   # after changing the schema
```
