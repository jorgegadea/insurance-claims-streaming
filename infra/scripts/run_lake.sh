#!/usr/bin/env bash
# One lake refresh on EMR Serverless now (the same job the schedule runs), then wait.
#   infra/scripts/run_lake.sh            # all,dq
#   infra/scripts/run_lake.sh check      # any spark_jobs command chain
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require_runtime
APP="$(tf_out emr_application_id)"
ROLE="$(tf_out emr_job_role_arn)"
DRIVER="$(tf_out emr_job_driver)"
if [ $# -gt 0 ]; then
  DRIVER="$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); d["SparkSubmit"]["EntryPointArguments"]=[sys.argv[2]]; print(json.dumps(d))' "$DRIVER" "$1")"
fi
RUN="$(aws emr-serverless start-job-run --application-id "$APP" --execution-role-arn "$ROLE" \
  --name "lake-manual" --job-driver "$DRIVER" --query jobRunId --output text)"
echo "job run $RUN"
while :; do
  STATE="$(aws emr-serverless get-job-run --application-id "$APP" --job-run-id "$RUN" \
    --query jobRun.state --output text)"
  echo "  $STATE"
  case "$STATE" in SUCCESS) break ;; FAILED|CANCELLED) exit 1 ;; esac
  sleep 20
done
aws glue start-crawler --name "$(tf_out crawler_name)" || true  # register new tables
