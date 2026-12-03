test:
    uv run pytest -q

lint:
    uv run ruff check .
    uv run ruff format --check .

typecheck:
    uv run basedpyright
