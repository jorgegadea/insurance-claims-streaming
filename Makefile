.PHONY: install lint typecheck test cov check up demo down

install:
	uv sync

lint:
	uv run ruff check .
	uv run ruff format --check .

typecheck:
	uv run mypy

test:
	uv run pytest tests/unit

cov:
	uv run pytest tests/unit --cov --cov-report=term-missing

check: lint typecheck cov

# --- infra (next phases) ---
up:
	docker compose up -d

demo:
	@echo "TODO: generator -> kafka -> flink -> delta (phase 2)"

down:
	docker compose down -v
