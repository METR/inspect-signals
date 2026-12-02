test:
    uv run pytest -q

lint:
    uv run ruff check .
    uv run ruff format --check .

# A small scripted eval (no provider is called) with the hook on. Prints each signal as it is
# written (each sample's slow_double tool call sits "in progress" for three seconds), then
# rebuilds the log from the signals alone and compares it with the log Inspect wrote.
demo:
    #!/usr/bin/env bash
    set -euo pipefail
    out=$(mktemp -d)
    uv run metr-signals show --follow "$out/signals" &
    follow=$!
    trap 'kill $follow 2>/dev/null || true' EXIT
    METR_SIGNALS_TO="$out/signals" TEST_SLOW_SECONDS=3 TEST_SLOW_EVERY_SAMPLE=1 \
        uv run python -m tests.run_small "$out/logs" > "$out/eval.txt" 2>&1 || { cat "$out/eval.txt"; exit 1; }
    sleep 0.5
    echo
    echo "Inspect's log compared with a log rebuilt from $out/signals:"
    uv run metr-signals compare "$out"/logs/*.eval "$out/signals"
