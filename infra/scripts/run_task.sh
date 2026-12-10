#!/usr/bin/env bash
# Run a one-off command in the tools task inside the VPC and wait for it.
#   infra/scripts/run_task.sh python -m tools.create_topics
#   infra/scripts/run_task.sh sh -c "python -m generator --sink kafka --policies 2000 \
#       --seed 42 --labels-out /tmp/l.jsonl --summary-out /tmp/s.json \
#       && python -m tools.verify_run --labels /tmp/l.jsonl --summary /tmp/s.json"
# Logs: CloudWatch /ecs/claims-dev-tools (printed at the end).
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require_runtime
[ $# -gt 0 ] || { echo "usage: $0 <command...>" >&2; exit 2; }
CLUSTER="$(tf_out ecs_cluster)"
TASKDEF="$(tf_out tools_task_definition)"
NETWORK="$(tf_json task_network)"
OVERRIDES="$(python3 -c 'import json,sys; print(json.dumps({"containerOverrides":[{"name":"tools","command":sys.argv[1:]}]}))' "$@")"
ARN="$(aws ecs run-task --cluster "$CLUSTER" --task-definition "$TASKDEF" --launch-type FARGATE \
  --network-configuration "{\"awsvpcConfiguration\": $NETWORK}" --overrides "$OVERRIDES" \
  --query 'tasks[0].taskArn' --output text)"
echo "task $ARN"
aws ecs wait tasks-stopped --cluster "$CLUSTER" --tasks "$ARN"
CODE="$(aws ecs describe-tasks --cluster "$CLUSTER" --tasks "$ARN" \
  --query 'tasks[0].containers[0].exitCode' --output text)"
echo "exit code $CODE  (logs: aws logs tail /ecs/${CLUSTER} --since 30m)"
[ "$CODE" = "0" ]
