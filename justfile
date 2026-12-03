test:
    uv run pytest -q

lint:
    uv run ruff check .
    uv run ruff format --check .
    uv run datamodel-codegen --check

typecheck:
    uv run basedpyright

# Write the Signal model from its schema, src/metr_signals/signal.openapi.yaml.
generate:
    uv run datamodel-codegen

# Run a scripted eval with the hook on and print each signal as it is written. One tool call stays
# in progress for three seconds. Then print whether the log rebuilt from the signals equals Inspect's.
demo:
    #!/usr/bin/env bash
    set -euo pipefail
    out=$(mktemp -d)
    uv run metr-signals show --follow "$out/signals" &
    follow=$!
    trap 'kill $follow 2>/dev/null || true' EXIT
    METR_SIGNALS_TO="$out/signals" TEST_SLOW_SECONDS=3 uv run python -m tests.run_eval_set "$out/logs" > "$out/eval.txt" 2>&1 \
        || { cat "$out/eval.txt"; exit 1; }
    sleep 0.5
    echo
    tail -1 "$out/eval.txt"
