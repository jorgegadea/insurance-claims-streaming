#!/usr/bin/env bash
# Submit the rules job unless it is already running (idempotent `make submit`).
set -euo pipefail
JOB_NAME="insurance-claims-rules"

if flink list -r 2>/dev/null | grep -q "${JOB_NAME}"; then
  echo "job ${JOB_NAME} already running"
  exit 0
fi
flink run -d -py /opt/app/flink_jobs/claims_job.py "$@"
