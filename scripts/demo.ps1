# Windows equivalent of `make demo` (no make needed). Run from the repo root:
#   powershell -ExecutionPolicy Bypass -File scripts/demo.ps1
param([int]$Policies = 2000, [int]$Rate = 500)
$ErrorActionPreference = "Stop"

function Step($name, [scriptblock]$cmd) {
    Write-Host "`n== $name ==" -ForegroundColor Cyan
    & $cmd
    if ($LASTEXITCODE -ne 0) { throw "$name failed (exit $LASTEXITCODE)" }
}

Step "build" { docker compose --profile tools build }
Step "up" { docker compose up -d --wait }
Step "submit" { docker compose exec -T jobmanager /opt/app/submit.sh }
Step "produce" {
    docker compose run --rm tools python -m generator --sink kafka `
        --bootstrap-servers redpanda:9092 --schema-registry http://redpanda:8081 `
        --policies $Policies --rate $Rate `
        --labels-out /data/run/labels.jsonl --summary-out /data/run/summary.json
}
Step "verify" {
    docker compose run --rm tools python -m tools.verify_run `
        --labels /data/run/labels.jsonl --summary /data/run/summary.json
}
Step "lake" { docker compose run --rm spark python -m spark_jobs all }
Step "verify-lake" {
    docker compose run --rm spark python -m spark_jobs check --labels /data/run/labels.jsonl
}
Step "gold sample" {
    docker compose run --rm spark python -m spark_jobs sql `
        "SELECT * FROM gold_agg_claims_monthly ORDER BY year_month, product"
}
Write-Host "`nFlink UI: http://localhost:8081   Redpanda Console: http://localhost:8080"
