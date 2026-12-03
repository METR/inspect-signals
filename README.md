# metr-signals

Makes an Inspect run publish a signal for everything Inspect records, to files for now, and converts an `.eval` log to signals and back with nothing lost (a log written by Inspect 0.3.113 or later).

A signal is a CloudEvents 1.0 event. Its attributes are defined in METR's [event spec](https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit); what this package delivers is in [Inspect writes signals to files](https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit).

**This branch is a prototype.** It runs against a local checkout of Inspect that has two changes of ours (see [The Inspect it runs on](#the-inspect-it-runs-on)), so it runs on `panda-dev` and nowhere else yet.

## Try it

```
uv sync
just demo    # a scripted eval with the hook on; prints each signal as it is written
just test    # 40 tests, about two minutes
```

`just demo` prints one line per signal while the eval runs: the stream, the signal's number in it, its type, and what it is about. Each sample's `slow_double` tool call takes three seconds, and its first signal is on screen for all of them:

```
sample/iGgRoysd  0018  span_begin             add
sample/iGgRoysd  0019  tool                   add                          in progress
sample/iGgRoysd  0020  span_end
sample/iGgRoysd  0021  tool                   add
sample/iGgRoysd  0022  span_begin             slow_double
sample/iGgRoysd  0023  tool                   slow_double                  in progress
sample/iGgRoysd  0024  span_end
sample/iGgRoysd  0025  tool                   slow_double
sample/iGgRoysd  0026  message
sample/iGgRoysd  0027  message
sample/iGgRoysd  0028  message
sample/iGgRoysd  0029  model                  mockllm/model                in progress
sample/iGgRoysd  0030  model                  mockllm/model
sample/iGgRoysd  0031  model                  mockllm/model
…
Inspect's log compared with a log rebuilt from /tmp/tmp.OykjHhxpPB/signals:
the same: every field, and the events in the same order
```

A model call is three signals because Inspect reports a finished call twice: once with the output, and again with how long it took.

## What is here

| File | What |
|---|---|
| `signal.py` | The `Signal` type, the JSON form (`NaN` and the infinities as `{"$numberDouble": "NaN"}`), and `Producer`, which stamps and numbers one producer's signals. Knows nothing of Inspect. |
| `exporters.py` | Destinations: the `Exporter` interface, the exporter and reader for a local directory, and `Offload`, which moves a signal's `data` over a size limit to a `PayloadStore`. Knows nothing of Inspect. |
| `processors.py` | What a producer hands signals to: the `Processor` interface and `BatchProcessor`, a queue and a worker thread whose lifecycle is a written-out state machine. Knows nothing of Inspect. |
| `inspect/produce.py` | The one place an Inspect object becomes a signal. The hook and the converter both build signals here. |
| `inspect/hook.py` | The Inspect hook. Subscribes to each sample's transcript and emits a signal when an event is recorded and again when it completes. Holds a sample at its next model call while signals cannot be written. |
| `inspect/convert.py` | `signals_from_log(path)` and `log_from_signals(signals)`. |
| `inspect/check.py`, `inspect/compare.py` | Put a log through signals and back, and list every field that differs. |
| `inspect/cli.py` | The `metr-signals` command. |

`import metr_signals` does not import Inspect; `import metr_signals.inspect` does.

## Settings

| Variable | What |
|---|---|
| `METR_SIGNALS_TO` | Where signals go: a local directory. The hook is off without it. |
| `METR_SIGNALS_JOB` | The Hawk job the run belongs to. With it every `source` starts `/runner/<job>/`, and signals carry `job`. Without it `source` starts `/inspect/` and signals carry no `job`. |
| `INSPECT_REQUIRED_HOOKS=metr_signals/signals` | Inspect's own setting: the eval fails at startup if the hook is missing. |

A directory holds JSON Lines files, one file per run, one signal per line of at most 1 MB. A signal that would be longer has its `data` in `data/<sha256>.json` and carries `dataref` and `datasha256`; of its `data` it keeps only the fields its type requires (below), which are the ones a consumer filters on. Reading the directory puts the whole `data` back. When the eval's `log_images` is off, Inspect keeps images out of its log and the hook keeps them out of signals.

## How Inspect fills a signal

| Attribute, or `data` | Value |
|---|---|
| `source` | `/runner/<job>/<run id>/sample/<sample uuid>` or `…/task/<task id>` under a Hawk job; `/inspect/<run id>/…` without one; `/log/<eval id>/…` for a finished log being converted. |
| `type` | `org.metr.inspect.<name>.v1` |
| `compartment` | `default` |
| `dataschema` | `urn:metr:inspect:<Inspect version>` |
| `subject` | `sample/<sample uuid>` or `task/<task id>` |
| `originid` | Inspect's uuid for the event. An event still in progress and the same event completed are two signals with one `originid`. |
| `data` | The Inspect object, as Inspect writes it to a log. |

| `<name>` | About | `data` |
|---|---|---|
| Inspect's own event names: `model`, `tool`, `sample_init`, `span_begin` and so on (27 in the pinned build) | a sample | The event. A model event lists the indexes of the messages it was sent in place of the messages. |
| `message` | a sample | `{index, message}`: one message of the conversation, sent once. |
| `call_message` | a sample | `{index, message}`: one message of a raw request to the provider, sent once. |
| `sample_attempt_start`, `sample_attempt_end` | a sample | The attempt number, and at the end the error and whether Inspect will retry. |
| `sample_end` | a sample | The finished sample without its events. |
| `task_start` | a task | The eval spec and the plan. |
| `task_end` | a task | The log's header: status, results, stats, error. |

The fields of `data` that stay in a signal when the rest is moved to storage (`required_fields` in `inspect/produce.py`):

| `<name>` | Fields kept |
|---|---|
| every Inspect event | `event`, `uuid`, `pending`, `timestamp`, `span_id` |
| `model` | those, and `model`, `role` |
| `tool` | those, and `function`, `id` |
| `message`, `call_message` | `index` |
| `task_start`, `task_end` | `eval_set_id`, `run_id`, `eval_id` |
| `sample_attempt_start`, `sample_attempt_end`, `sample_end` | those ids, and `sample_id`; an attempt's `attempt`, and at its end `will_retry` |

## Commands

```
metr-signals show [--follow] <directory>         one line per signal, in the order written
metr-signals compare <log.eval> <directory>      rebuild the log's task from the signals and list what differs
metr-signals check <log.eval> [<log.eval> ...]   each sample to signals and back; counts and field paths only
metr-signals from-log <log.eval> <directory>     write a log's signals to a directory
metr-signals to-log <directory> <out-directory>  rebuild a log for each task the signals are about
```

From Python:

```python
from metr_signals import read_signals
from metr_signals.inspect import check_log, log_from_signals, logs_from_signals, signals_from_log

signals = signals_from_log("run.eval")
log = log_from_signals(read_signals("signals/"))  # one task; logs_from_signals for a run of several
report = check_log("run.eval")
```

## Exporters and processors

The split and the names are [OpenTelemetry's](https://opentelemetry.io/docs/specs/otel/trace/sdk/), with `behind` added to the processor.

```python
class Exporter(Protocol):  # a destination
    def export(self, signals: Sequence[Signal]) -> list[Failure]: ...  # blocks; [] means it has them all
    def shutdown(self) -> None: ...


@dataclass(frozen=True)
class Failure:
    signal: Signal
    retriable: bool  # sending it again could work
    reason: str


class Processor(Protocol):  # what a producer hands signals to
    def emit(self, signal: Signal) -> None: ...  # called where the producer cannot wait
    @property
    def behind(self) -> bool: ...  # a signal has gone unwritten for longer than is tolerated
    async def force_flush(self, timeout: float | None = None) -> bool: ...  # True once all are written
    async def shutdown(self, timeout: float | None = None) -> bool: ...  # True if nothing was lost


class PayloadStore(Protocol):  # the interface of AWS's payload-offloading library
    def store(self, payload: bytes) -> str: ...  # returns the pointer that goes in `dataref`
    def get(self, pointer: str) -> bytes: ...
```

For a local directory the hook builds `BatchProcessor(Offload(DirectoryExporter, 1 MB, DirectoryPayloads))`:

- `DirectoryExporter` appends each signal as a line.
- `Offload` passes a signal on unless its JSON is over the limit, in which case it stores `data` first and passes the signal on with `dataref`, `datasha256` and only the fields of `data` its type requires. If the signal is still over the limit with those, it goes on with no `data` and a critical log line says so. It refuses a signal that is over the limit even then, or has no `data` to move, and one that is not JSON.
- `BatchProcessor` is a queue and one worker thread between `emit` and `export`. `emit` adds to the queue and returns; the thread is the only caller of the exporter.

Two differences from OpenTelemetry's batch processor:

- **It keeps what it can still send.** A signal whose failure is retriable is exported again every second, ahead of everything emitted after it, until it is written. OpenTelemetry's drops it. A signal the destination refuses is logged and dropped.
- **It says when it is behind.** `behind` is true once the oldest unwritten signal was emitted more than five seconds ago (`tolerance`), and when signals have been lost. A producer that must not run far ahead of its signals reads it and waits on `force_flush` while it is true. Reading it waits on nothing.

Signals reach the exporter in the order they were emitted. Order at the destination is then the exporter's to keep. The directory's exporter fails a signal in a way worth retrying only together with every signal after it in the batch, so a stream is written in order. A destination that can fail one signal of a batch and take the ones after it (EventBridge answers for each entry) has them out of order, and its consumer orders a stream by `sequence`.

### The processor's lifecycle

```mermaid
stateDiagram-v2
    [*] --> Ready
    Ready --> Retrying: an export leaves retriable failures, or raises
    Retrying --> Ready: an export leaves none
    Retrying --> Retrying: a second later, still failing
    Ready --> Draining: shutdown(timeout), or the program exits
    Retrying --> Draining: shutdown(timeout), or the program exits
    Draining --> Closed: the queue is empty
    Draining --> Closed: the deadline passes
    Closed --> [*]
```

| State | What it means |
|---|---|
| `Ready` | The destination took the last export. What is queued is exported at once. |
| `Retrying` | The last export failed in a way worth retrying. The worker exports the queue again every second, on its own clock: no signal and no waiter has to prompt it. |
| `Draining` | `shutdown` was called. No new signal is taken. The worker keeps exporting until the queue is empty or the deadline passes, then calls the exporter's own `shutdown`. |
| `Closed` | The end. `lost` is how many signals were emitted and never written: those still queued when the deadline passed, and those emitted after shutdown began. The loss is logged with the destination's last error. |

Every state leads to `Closed` and nothing leaves it. The states are a closed type in `processors.py` (`Ready | Retrying | Draining | Closed`), and `BatchProcessor`'s docstring has the full table of transitions.

- **`shutdown(timeout)`** always ends: at the deadline if the destination is still down, and a second after it if the worker is inside a call to the exporter that does not return. When it returns, the exporter's own `shutdown` has run, unless the worker is still inside that call.
- **A second `shutdown`** changes nothing; the first deadline stands. The one exception is a drain that had no deadline, which takes the first one it is given.
- **A program that exits without calling `shutdown`** gets five seconds at interpreter exit to write what is queued, as OpenTelemetry's and Sentry's SDKs do. A drain already under way keeps its own deadline, and each processor still open gets its time in turn.
- **An exporter that raises**, where it should return failures, is treated as a destination that is down: the error is logged with its traceback, the batch is kept, and the worker tries again every second. Kafka, OpenTelemetry and Sentry catch everything at the top of their worker loop in the same way.

The shape comes from systems that do this in production: the states from gRPC's channel connectivity (`READY`, `TRANSIENT_FAILURE`, `SHUTDOWN`) and Kafka's transaction manager, which write theirs out; the drain-until-a-deadline-then-count-what-is-left rule from Kafka's `close(timeout)`; the interface from OpenTelemetry. Notes with links: `inspect-notes/results-v2/signals/research-processor-lifecycle.md`.

## What the hook does when signals cannot be written

Inspect awaits a hook before every attempt at a model generation, retries included (`on_before_model_generate`). There the hook reads the processor's `behind`. While it is false, which is the ordinary case, the hook returns at once and the call costs nothing. Once a signal has gone unwritten for more than five seconds it is true, and the sample waits there, for as long as it takes, until `force_flush()` says every signal emitted so far is written. A sample waits nowhere else; the end of the run waits up to 30 seconds (below).

Waiting for the signals before every model call was measured and dropped: about 1 ms a call for a local directory, but 44, 129 and 308 ms a call when one export takes 15, 60 and 200 ms, as a network destination's does.

The hold works as Inspect's own hard pause does (`inspect ctl task pause --now`, [design](https://github.com/METR/inspect_ai/blob/89dafbcb6af4a192307f13c8dca53cf1dbc5b1b0/design/ctl/pause-resume.md)): samples stop at their next model call, calls under way finish, held time is not working time, and the time limit keeps running. The pause also holds provider-native compaction, which this hold does not.

- When a model is called, no signal has been unwritten for more than five seconds. Up to five seconds of signals can still be on their way.
- A provider-native compaction request ([`Model.compact`](https://github.com/METR/inspect_ai/blob/89dafbcb6af4a192307f13c8dca53cf1dbc5b1b0/src/inspect_ai/model/_model.py#L1530), which Inspect's `CompactionNative` uses) is not held: Inspect makes it without awaiting the hook. The generation after it is held. Inspect's hard pause does hold it ([`wait_generate_dispatch`](https://github.com/METR/inspect_ai/blob/89dafbcb6af4a192307f13c8dca53cf1dbc5b1b0/src/inspect_ai/_control/pause.py#L620)).
- Model calls and tool calls already under way run to their end, and their signals wait in memory.
- The processor logs the destination's error when it starts failing and every 60 seconds after. Each held sample logs that it is held, when the hold begins and every 60 seconds after, so its own record shows it.
- When an export succeeds, every waiting sample goes on. The wait does not give up.
- Time spent held is waiting, not working: the wait is inside Inspect's `suspend_working_limit()`, so it is not charged to a sample's `working_limit`. A sample's `time_limit` is clock time and keeps running, so a sample whose time limit passes while it is held ends with that limit, without another model call. A model call's `timeout`, the time its retries may take, keeps running too: after a hold longer than that, the call gets one attempt.
- A value of `METR_SIGNALS_TO` there is no exporter for holds the run at its first model call, since nothing can be written: anything with a scheme other than `file://` (`s3://…`, `arn:…`), or an empty value. An error says so at once.
- At the end of a run the hook shuts the processor down with a 30-second deadline. Signals still unwritten then are lost, the loss is logged, and the run ends. Ctrl-C on a held run therefore ends it within that time, with the processor closed when `eval()` returns.

What does not hold a run: a signal the destination refuses (dropped, so its stream has a gap in `sequence`), and a fault in the hook itself (Inspect logs a hook's error and carries on).

Other things that can go wrong with a local directory:

- **The disk fills in the middle of a write.** The file is left with half a line. The exporter reports the signals whose lines are not whole in the file, ends the half line before its next write, and the reader passes over it. No signal is written twice.
- **The process is killed.** A last line cut short is passed over by the reader. One that lacks only its newline is a whole signal, and is read.

## The Inspect it runs on

`pyproject.toml` points at `../inspect_ai-wt-signals-api`: the Inspect commit Hawk's runner uses ([`89dafbcb6`](https://github.com/METR/inspect_ai/commit/89dafbcb6af4a192307f13c8dca53cf1dbc5b1b0)) plus one local commit, which is [`inspect-fork.patch`](inspect-fork.patch) here (77 lines added and 2 removed, 45 of them a test). It makes two things public:

- `Transcript.subscribe()`, as upstream [inspect_ai#5537](https://github.com/UKGovernmentBEIS/inspect_ai/pull/5537) proposes. A subscriber hears of each event when Inspect records it. A hook hears of it only once it is complete.
- `condense_model_event_with_indices`, `MessagePoolIndex` and `CallPoolIndex`, exported from `inspect_ai.log`. They number a conversation's messages one model call at a time.

Nothing has been pushed to METR's fork of Inspect.

## What the tests show

Each test in `tests/test_signals.py` runs a scripted eval (no provider is called, nothing is mocked) with the hook on, rebuilds a log from the signals the hook wrote, and compares it with the log Inspect wrote, events in order. After each one a fixture checks that the hook never made Inspect read a log inside its event loop: the log Inspect hands a hook at the end of a task reads its whole file, every sample, without awaiting, the first time its reductions are looked at.

| Test | What it covers |
|---|---|
| Kitchen-sink task, three times | Mid-sample scoring, a sandbox, a typed store, a sample that fails and is retried, a `NaN` score, custom timelines, two epochs. The second time with Hawk's `INSPECT_TRANSCRIPT_BOUNDED=true` and a sample longer than the 100 events Inspect then keeps in memory. The third time with a size limit of 1,500 bytes, so most signals' `data` goes to storage and comes back. Also the file round trip, and that a tool call's first signal comes before the sandbox command the tool ran. |
| A task retried by `eval_set()` | The second attempt runs only the failed sample. |
| A run killed and started again | `SIGKILL` while a tool call is in progress; the tool call's first signal is already in the file. |
| A sample resumed from a checkpoint | `SIGKILL` in an agent's third turn. Inspect resumes the sample under a new uuid, so it is a new stream; the events restored from the checkpoint are in it under the ids they had in the killed run. |
| A sample retried from a checkpoint in the same run | The retry keeps the sample's uuid and starts with events the first attempt recorded. Each attempt is published whole. |
| A run on trio | Inspect's other async backend. |
| Two tasks in one run | Each task's log is rebuilt from the one directory, in Python and through `metr-signals compare`, `check` and `to-log`. |
| Samples that go the ways a real run can, with `log_images` on and off | A sandbox whose setup script fails, so Inspect calls no attempt hook for the sample; an image in the input; a tool result that is half a surrogate pair, which UTF-8 cannot hold. |
| A run whose signals cannot be written | With no tolerance, the first sample reaches its first model call and stays there, with no model call made. When the directory can be written the run goes on by itself, and ends with every signal written. |
| Signals that cannot be written from the middle of a sample, twice | The destination goes down for four seconds inside a tool call. The tolerance is one second, the sample's next tool call takes a second and a half, and each sample has a limit of three. When a model is called, no signal has been unwritten for longer than the tolerance. With a `working_limit` both samples go on after the outage and finish. With a `time_limit` both end with that limit, still held. Either way the rebuilt log is the same and each sample's record says it was held. |
| A held run can be stopped, three times | Held by an unwritable directory, by an address there is no exporter for, and by an exporter that raises every time. The held run uses under a second of CPU in three seconds, and Ctrl-C ends it, with its processor closed when the run returns. |
| Signals under a Hawk job | `job`, `compartment`, and the `source` and `type` prefixes the Signal Stream will hold a runner to; `source` within EventBridge's 128 characters. |
| Imports | `import metr_signals` does not import Inspect. |

`tests/test_processor.py` has a test for each path through the processor's states: `Ready` to `Closed`; signals emitted while an export is running; `Retrying` on its own clock, with a refused signal dropped; `Draining` that finishes when the destination comes back in time; `Draining` that ends at its deadline and says what is lost and why; a drain with no deadline that is given one; a `shutdown` that returns only once the exporter has shut down; a `shutdown` whose export never returns; a program that exits without `shutdown`; an exporter that raises twice and is tried again; `behind`, false until a signal has gone unwritten for longer than the tolerance; and a destination that refuses every signal.

`tests/test_exporters.py` covers which addresses are a local directory; `Offload`, with the fields a type requires kept and dropped only when they are themselves too long; a write cut short at every byte position, after which nothing is lost and nothing is in the file twice; a disk that really fills (a file-size limit); and reading a directory whose payload is missing or altered, or whose last line is cut inside a character.

Also run, outside the test suite:

- `metr-signals check`'s round trip over the 10,002 most recent production samples (2026-12-03, on commit `8ac1f1c`, two commits before this one; 2,333 log files from 287 eval sets, 11.2 million signals, the largest 46 MB, two of the logs 1.5 GB each): none differed and none failed.
- Three live runs against real providers with the hook on (2026-12-03, on this code): a lead agent with a hand-off sub-agent, a sub-agent as a tool, parallel tool calls and a chain of six tool calls of two seconds each, on Claude Haiku 4.5 and on GPT-5 mini, and Claude Code through the sandbox bridge with Hawk's bounded-transcript setting. Each rebuilt log was the same as Inspect's, and every tool call and model call had a first signal written while it was in progress. Spyglass shows the same page for a run as Inspect logged it and as rebuilt from its signals. Inspect awaited the hook once for every model call in all three (20, 17 and 11 calls), Claude Code's through the bridge included, so that is where a bridge agent is held too.
- Two of those runs again with the destination down for 20 seconds from the run's third model call: the Haiku agents, and Claude Code through the bridge. Model calls went on for the first five seconds of the outage (12 and 2 of them). None began in the fifteen seconds after that, and the next began 20.1 seconds after the outage did, in both runs (5 and 6 calls followed). No model was called with a signal unwritten for longer than the five seconds, no signal was lost, and each rebuilt log was the same as Inspect's. In each run one sample was still calling its model when the five seconds were up, and its record says it was held.

## Not done

- No run on Hawk with this code. The runner needs an Inspect build with the two changes.
- A provider-native compaction request is not held (see above). Holding it needs Inspect to await a hook there, or the hold to go through Inspect's own pause gate.
- While a run is held, the calls already under way keep producing signals, and they wait in memory without limit.
- The retry is every second, with no backoff. That suits a local directory; a network destination wants a growing delay (Kafka goes from 100 ms to 1 s, gRPC from 1 s to 120 s).
- Turning a very large signal into JSON holds Python's interpreter lock (about 0.4 seconds for a 50 MB signal), so the worker thread stalls the run's event loop for that long.
- With `log_images` off, a signal has every base64 data URI replaced. Inspect replaces images and other media and leaves a data URI that is plain text (a tool's text result, a score's answer or metadata, a sample's metadata), so there a rebuilt log holds the placeholder where Inspect's holds the data URI. Matching Inspect exactly needs its own walker, which is private.
- A log written before Inspect 0.3.113 (July 2025) has events without ids, and one from before 0.3.70 (February 2025) has samples without them. Both are refused with that reason, and `metr-signals check` fails them.
