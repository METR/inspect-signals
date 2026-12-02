# metr-signals

Inspect logs as a stream of signals, and back.

A signal is a CloudEvents 1.0 event whose body is an Inspect object, written the way Inspect writes it to a log. This package has:

- **The format** (`fmt.py`): the keys, the signal types, and the one place an Inspect object becomes a signal.
- **A hook** (`hook.py`) that writes signals while an eval runs. Inspect loads it when the package is installed. It is off unless `METR_SIGNALS_FILE` names a file, and then it writes one signal per line.
- **A converter** (`convert.py`): `signals_from_log` reads a finished `.eval` into signals, and `log_from_signals` rebuilds a log from signals alone.
- **A checker** (`check.py`): `check_log` turns every sample of a log into signals and back and reports any field that differs. Run it over real logs to prove nothing is lost.

The keys and what they mean are METR's event spec ("Event spec: every signal is a CloudEvent"); this package is how one publisher, Inspect, fills them. This is v0: signals go to a file, and the `.eval` is still the record.

## The keys, as Inspect fills them

```ts
type Signal = {
  specversion: "1.0";
  id: string;           // a UUID made from source and sequence
  source: string;       // one numbered stream: "/inspect/<run id>/sample/<uuid>"
  sequence: string;     // 1, 2, 3… within source; ten digits
  type: string;         // "org.metr.inspect.<name>.v1"
  dataschema: string;   // "urn:metr:inspect:<Inspect version>"
  subject: string;      // "sample/<sample uuid>" or "task/<task id>"
  time: string;
  dataclassification: "restricted" | "internal";  // whoever may read `job`, or any staff when there is no job
  job?: string;         // the eval set id
  originid?: string;    // Inspect's own id for the event
  data: object;
};
```

## The types

| `<name>` | About | `data` |
|---|---|---|
| Inspect's own event names: `model`, `tool`, `sample_init`, `span_begin` and so on (27 in the pinned build) | a sample | The event, as Inspect writes it to a log. A model event lists the indexes of the messages it was sent in place of the messages. |
| `message` | a sample | `{index, message}`: one message of the conversation, sent once. |
| `call_message` | a sample | `{index, message}`: one message of a raw request to the provider, sent once. |
| `sample_attempt_start`, `sample_attempt_end` | a sample | The attempt number, and at the end the error and whether Inspect will retry. |
| `sample_end` | a sample | The finished sample without its events. |
| `task_start` | a task | The eval spec and the plan. |
| `task_end` | a task | The log's header: status, results, stats, error. |

## Use

```python
from metr_signals import signals_from_log, log_from_signals, write_jsonl, read_jsonl, check_log

write_jsonl(signals_from_log("run.eval"), "run.signals.jsonl")
log = log_from_signals(read_jsonl("run.signals.jsonl"))
report = check_log("run.eval")  # counts and field paths, never values from the log
```

To write signals from a live eval, install the package where Inspect runs and set `METR_SIGNALS_FILE=/path/to/signals.jsonl`. Set `INSPECT_REQUIRED_HOOKS=metr_signals/signals` to make the eval fail at startup if the hook is missing.

## Develop

```
uv sync
just test
```

The tests run a scripted eval (no provider is called) with the hook on, then rebuild the log from the hook's signals and from the log's own signals and compare. `pyproject.toml` pins the Inspect build Hawk's runner uses, because the library uses one function from Inspect's private modules; move the pin when Hawk's moves and run the tests.
