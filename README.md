# metr-signals

Signals as METR's event spec defines them ([Event spec: every signal is a CloudEvent](https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit)), and Inspect as a producer of them.

## The signal type

The signal's schema is [`src/metr_signals/signal.openapi.yaml`](src/metr_signals/signal.openapi.yaml): a CloudEvents 1.0 event, the spec's attributes around `data` in its source's own format. A producer or consumer in any language generates its type from that file. `metr_signals.Signal` is the Python one; `just generate` writes its model, and `just lint` fails if the two differ.

- `Signal.to_json()` and `Signal.from_json()` are the spec's form over HTTP: one line of strict JSON. A number JSON cannot hold is written `{"$numberDouble": "NaN"}` (`encode_data`, and `decode_data` to turn it back).
- `Producer(source_start, job)` mints signals. `producer.signal(type, stream, time, data)` is the next signal of the stream `<source_start>/<stream>`, numbered from 1.

## Develop

```
uv sync
just lint
just typecheck
just test
just generate   # after changing the schema
```
