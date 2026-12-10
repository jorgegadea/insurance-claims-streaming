.PHONY: install lint typecheck test cov check test-flink test-spark generate up submit produce verify verify-metrics lake verify-lake dq dlq-replay sql demo chaos status cancel logs down tf-check aws-package

COMPOSE := docker compose
RUN_DIR := /data/run
POLICIES ?= 2000
RATE ?= 500

# --- dev ---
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

test-flink:  ## real PyFlink pipeline on a local mini-cluster (JVM + Python 3.11)
	uv run --python 3.11 --with apache-flink==1.20.1 --with "setuptools<81" pytest tests/integration

test-spark:  ## Silver/Gold transformations on local Spark + Delta (JVM + Python 3.11)
	uv run --python 3.11 --with pyspark==4.1.1 --with delta-spark==4.2.0 pytest tests/spark

generate:  ## offline sample: data/sample/{events,labels}.jsonl + summary.json
	uv run python -m generator --policies $(POLICIES) --seed 42

# --- local stack ---
up:
	$(COMPOSE) --profile tools build
	$(COMPOSE) up -d --wait

submit:
	$(COMPOSE) exec -T jobmanager /opt/app/submit.sh

produce:
	$(COMPOSE) run --rm tools python -m generator --sink kafka \
		--bootstrap-servers redpanda:9092 --schema-registry http://redpanda:8081 \
		--policies $(POLICIES) --rate $(RATE) \
		--labels-out $(RUN_DIR)/labels.jsonl --summary-out $(RUN_DIR)/summary.json

verify:
	$(COMPOSE) run --rm tools python -m tools.verify_run \
		--labels $(RUN_DIR)/labels.jsonl --summary $(RUN_DIR)/summary.json

verify-metrics:  ## Prometheus counters vs ground truth (dashboards show the truth)
	$(COMPOSE) run --rm tools python -m tools.verify_metrics \
		--labels $(RUN_DIR)/labels.jsonl --summary $(RUN_DIR)/summary.json

lake:  ## Kafka -> Bronze -> Silver (MERGE) -> Gold, availableNow
	$(COMPOSE) run --rm spark python -m spark_jobs all

verify-lake:
	$(COMPOSE) run --rm spark python -m spark_jobs check --labels $(RUN_DIR)/labels.jsonl

dlq-replay:  ## DLQ triage (dry run); APPLY=1 re-produces repairable records to raw
	$(COMPOSE) run --rm tools python -m tools.dlq_replay --export /data/dlq $(if $(APPLY),--apply,)

dq:  ## data quality suite on Silver/Gold (spark_jobs/config/quality.yaml)
	$(COMPOSE) run --rm spark python -m spark_jobs dq

Q ?= SELECT * FROM gold_agg_claims_monthly ORDER BY year_month, product
sql:  ## make sql Q="SELECT ..."  (views: bronze_*, silver_*, gold_*)
	$(COMPOSE) run --rm spark python -m spark_jobs sql "$(Q)"

demo: down up submit produce verify verify-metrics lake verify-lake dq  ## clean slate every time

chaos:  ## kill -9 the TaskManager mid-stream, then verify (fresh stack: make down up submit chaos)
	./scripts/chaos.sh

status:
	$(COMPOSE) exec -T jobmanager flink list

cancel:
	$(COMPOSE) exec -T jobmanager bash -c 'flink list -r | grep -oE "[0-9a-f]{32}" | xargs -r -n1 flink cancel'

logs:
	$(COMPOSE) logs -f --tail=100 jobmanager taskmanager

down:  ## --profile tools: also remove the lake volume (stale Spark checkpoints vs a new Kafka)
	$(COMPOSE) --profile tools down -v

# --- AWS (infra/README.md) ---
TF_DEV := infra/terraform/envs/dev

tf-check:  ## fmt, validate, tflint (AWS ruleset), terraform test: no AWS account needed
	terraform -chdir=infra/terraform fmt -check -recursive
	terraform -chdir=$(TF_DEV) init -backend=false -input=false >/dev/null
	terraform -chdir=$(TF_DEV) validate
	cd infra/terraform && tflint --init --config "$$(pwd)/.tflint.hcl" \
		&& tflint --recursive --config "$$(pwd)/.tflint.hcl"
	terraform -chdir=$(TF_DEV) test

aws-package:  ## dist/aws: Managed Flink zip, EMR Serverless zip + jar, checked against Terraform
	infra/artifacts/package.sh

