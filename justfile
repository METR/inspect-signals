test:
    uv run pytest -q

lint:
    uv run ruff check .
    uv run ruff format --check .

typecheck:
    uv run basedpyright

# A small scripted eval (no provider is called) with the hook on. Prints each signal as it is
# written (the second sample's slow_double call sits "in progress" for three seconds), then says
# whether a log rebuilt from the signals alone is the log Inspect wrote.
demo:
    #!/usr/bin/env bash
    set -euo pipefail
    out=$(mktemp -d)
    uv run metr-signals show --follow "$out/signals" &
    follow=$!
    trap 'kill $follow 2>/dev/null || true' EXIT
    METR_SIGNALS_TO="$out/signals" TEST_SLOW_SECONDS=3 uv run python -m tests.run_small "$out/logs" > "$out/eval.txt" 2>&1 \
        || { cat "$out/eval.txt"; exit 1; }
    sleep 0.5
    echo
    tail -1 "$out/eval.txt"
