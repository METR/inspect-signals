# metr-signals

Makes an Inspect run publish a signal for everything Inspect records, to files for now, and converts any `.eval` log to signals and back with nothing lost.

A signal is a CloudEvents 1.0 event. Its keys are defined in METR's [event spec](https://docs.google.com/document/d/1vBdi5TeEicJO2NdFirj_nPfSA5ME8WIBJi8RZinN8Dk/edit); what this package delivers is in [Inspect writes signals to files](https://docs.google.com/document/d/1H7o8T8VhAVExh0txhJzyekRH5cA-A68g3Au24qmdkWU/edit).

**This branch is a prototype.** It runs against a local checkout of Inspect that has two changes of ours (see [The Inspect it runs on](#the-inspect-it-runs-on)), so it runs on `panda-dev` and nowhere else yet.

## Try it

```
uv sync
just demo    # a scripted eval with the hook on; prints each signal as it is written
just test    # 20 tests, a little over a minute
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
| `signal.py` | The `Signal` type, the JSON form (`NaN` and the infinities as `{"$numberDouble": "NaN"}`), and `Publisher`, which stamps and numbers one publisher's signals. Knows nothing of Inspect. |
| `writers.py` | The writer interfaces, the writer and reader for a local directory, and `Buffered`. Knows nothing of Inspect. |
| `inspect/produce.py` | The one place an Inspect object becomes a signal. The hook and the converter both build signals here. |
| `inspect/hook.py` | The Inspect hook. Subscribes to each sample's transcript and writes a signal when an event is recorded and again when it completes. |
| `inspect/convert.py` | `signals_from_log(path)` and `log_from_signals(signals)`. |
| `inspect/check.py`, `inspect/compare.py` | Put a log through signals and back, and list every field that differs. |
| `inspect/cli.py` | The `metr-signals` command. |

`import metr_signals` does not import Inspect; `import metr_signals.inspect` does.

## Settings

| Variable | What |
|---|---|
| `METR_SIGNALS_TO` | Where signals go: a local directory. The hook is off without it. |
| `METR_SIGNALS_JOB` | The Hawk job the run belongs to. With it every `source` starts `/runner/<job>/`, and signals carry `job` and `dataclassification: restricted`. Without it `source` starts `/inspect/` and signals are `internal`. |
| `INSPECT_REQUIRED_HOOKS=metr_signals/signals` | Inspect's own setting: the eval fails at startup if the hook is missing. |

A directory holds JSON Lines files, one file per run, one signal per line. When the eval's `log_images` is off, Inspect keeps images out of its log and the hook keeps them out of signals.

## How Inspect fills the spec's keys

| Key | Value |
|---|---|
| `source` | `/runner/<job>/<run id>/sample/<sample uuid>` or `…/task/<task id>` under a Hawk job; `/inspect/<run id>/…` without one; `/log/<eval id>/…` for a finished log being converted. |
| `type` | `org.metr.inspect.<name>.v1` |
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

## Writers

```python
class Writer(Protocol):
    async def write(self, signals: Sequence[Signal]) -> None: ...  # returns once the destination has them


class Flusher(Protocol):
    async def flush(self, timeout: float | None = None) -> None: ...


class Closer(Protocol):
    async def close(self) -> None: ...


class Limited(Protocol):
    max_signal_bytes: int
```

`write` raises `SignalsNotWritten`, which names the signals worth sending again (`unwritten`) and the ones the destination refused (`rejected`).

`DirectoryWriter` is the one destination here. `Buffered(inner)` is what the hook writes to: Inspect calls a transcript subscriber where it cannot wait, so `Buffered.put` returns at once and a thread of its own hands the signals to `inner`, sending again what `inner` could not take. The hook waits on `flush` at the end of each sample, each task and the run, for at most 30 seconds, and a write that fails never stops the run.

What happens when things go wrong:

- **The destination is down.** `Buffered` keeps the signals and tries again every second. Each `flush` gives up after its timeout and says which signals are not written.
- **The destination refuses a signal.** It is dropped and the next `flush` reports it. The rest go through.
- **A writer raises anything but `SignalsNotWritten`.** The sending thread stops, and from then on `put` and `flush` raise at once, so the stream ends where it can be seen.
- **The disk fills in the middle of a write.** The file is left with half a line. The whole batch is written again once there is room, and the reader passes over the half line and the signals that are there twice.
- **The process is killed.** A last line with no end is passed over by the reader.

## The Inspect it runs on

`pyproject.toml` points at `../inspect_ai-wt-signals-api`: the Inspect commit Hawk's runner uses ([`89dafbcb6`](https://github.com/METR/inspect_ai/commit/89dafbcb6af4a192307f13c8dca53cf1dbc5b1b0)) plus one local commit, which is [`inspect-fork.patch`](inspect-fork.patch) here (77 lines added and 2 removed, 45 of them a test). It makes two things public:

- `Transcript.subscribe()`, as upstream [inspect_ai#5537](https://github.com/UKGovernmentBEIS/inspect_ai/pull/5537) proposes. A subscriber hears of each event when Inspect records it. A hook hears of it only once it is complete.
- `condense_model_event_with_indices`, `MessagePoolIndex` and `CallPoolIndex`, exported from `inspect_ai.log`. They number a conversation's messages one model call at a time.

Nothing has been pushed to METR's fork of Inspect.

## What the tests show

Each test in `tests/test_signals.py` runs a scripted eval (no provider is called, nothing is mocked) with the hook on, rebuilds a log from the signals the hook wrote, and compares it with the log Inspect wrote, events in order. After each one a fixture checks that the hook never made Inspect read a log inside its event loop: the log Inspect hands a hook at the end of a task reads its whole file, every sample, without awaiting, the first time its reductions are looked at.

| Test | What it covers |
|---|---|
| Kitchen-sink task, twice | Mid-sample scoring, a sandbox, a typed store, a sample that fails and is retried, a `NaN` score, custom timelines, two epochs. The second time with Hawk's `INSPECT_TRANSCRIPT_BOUNDED=true` and a sample longer than the 100 events Inspect then keeps in memory. Also the file round trip, and that a tool call's first signal comes before the sandbox command the tool ran. |
| A task retried by `eval_set()` | The second attempt runs only the failed sample. |
| A run killed and started again | `SIGKILL` while a tool call is in progress; the tool call's first signal is already in the file. |
| A sample resumed from a checkpoint | `SIGKILL` in an agent's third turn. Inspect resumes the sample under a new uuid, so it is a new stream; the events restored from the checkpoint are in it under the ids they had in the killed run. |
| A sample retried from a checkpoint in the same run | The retry keeps the sample's uuid and starts with events the first attempt recorded. Each attempt is published whole. |
| A run on trio | Inspect's other async backend. |
| Two tasks in one run | Each task's log is rebuilt from the one directory, in Python and through `metr-signals compare`, `check` and `to-log`. |
| Samples that go the ways a real run can, with `log_images` on and off | A sandbox whose setup script fails, so Inspect calls no attempt hook for the sample; an image in the input; a tool result that is half a surrogate pair, which UTF-8 cannot hold. |
| A destination that cannot be written | The run succeeds, and the failure is logged. |
| Signals under a Hawk job | `job`, `dataclassification`, and the `source` and `type` prefixes the bus will hold a runner to; `source` within EventBridge's 128 characters. |
| Imports | `import metr_signals` does not import Inspect. |

`tests/test_writers.py` puts `Buffered` and the directory through each line of "What happens when things go wrong" above. Its destinations are scripted, except the full disk, which is a real file-size limit.

Also run on 2026-12-02, outside the test suite:

- `metr-signals check`'s round trip over 10,338 recent production samples (1,333 log files from 245 eval sets, 8.2 million signals, the largest 46 MB): none differed. This ran on commit `3dd51ff`; the commit after it changed the live hook and the directory reader, which the check does not use.
- Three live runs against real providers with the hook on: a lead agent with a hand-off sub-agent, a sub-agent as a tool and parallel tool calls, on Claude Haiku 4.5 and on GPT-5 mini, and Claude Code through the sandbox bridge with Hawk's bounded-transcript setting. Each rebuilt log was the same as Inspect's, and every tool call and model call had a first signal written while it was in progress.

## Not done

- No run on Hawk with this code. The runner needs an Inspect build with the two changes.
- `Buffered` has no limit on what it holds while a destination is down.
- With `log_images` off, a signal has every base64 data URI replaced. Inspect replaces images and other media and leaves a data URI that is plain text (a tool's text result, a score's answer or metadata, a sample's metadata), so there a rebuilt log holds the placeholder where Inspect's holds the data URI. Matching Inspect exactly needs its own walker, which is private.
- A log written before Inspect 0.3.113 (July 2025) has events without ids, and one from before 0.3.70 (February 2025) has samples without them. Both are refused with that reason, and `metr-signals check` fails them.
