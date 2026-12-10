.PHONY: install lint typecheck test cov check generate produce up demo down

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

# --- synthetic data ---
generate:  ## offline sample: data/sample/events.jsonl + labels.jsonl (ground truth)
	uv run python -m generator --policies 2000 --seed 42

produce:   ## stream to local Kafka (needs `make up`, phase 3)
	uv run --extra kafka python -m generator --sink kafka --policies 2000 --rate 200

# --- infra (next phases) ---
up:
	docker compose up -d

demo:
	@echo "TODO: generator -> kafka -> flink -> delta (phase 2)"

down:
	docker compose down -v
