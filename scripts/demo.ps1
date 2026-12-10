# Windows equivalent of `make demo` (no make needed). Run from the repo root:
#   powershell -ExecutionPolicy Bypass -File scripts/demo.ps1
param([int]$Policies = 2000, [int]$Rate = 500)
$ErrorActionPreference = "Stop"

function Step($name, [scriptblock]$cmd) {
    Write-Host "`n== $name ==" -ForegroundColor Cyan
    & $cmd
    if ($LASTEXITCODE -ne 0) { throw "$name failed (exit $LASTEXITCODE)" }
}

Step "up" { docker compose up -d --build --wait }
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
Write-Host "`nFlink UI: http://localhost:8081   Redpanda Console: http://localhost:8080"
