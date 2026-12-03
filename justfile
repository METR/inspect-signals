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
