#!/usr/bin/env bash
# Build the tools image (same Dockerfile as the local stack) and push it to ECR, tagged with
# the git sha. Then: terraform apply -var image_tag=<sha> so the task definition uses it.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require_runtime
REPO="$(tf_out ecr_repository)"
TAG="${1:-$(git -C "$ROOT" rev-parse --short=12 HEAD)}"
REGION="$(tf_out region)"
aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "${REPO%%/*}"
docker build --platform linux/amd64 -f "$ROOT/docker/flink/Dockerfile" -t "$REPO:$TAG" "$ROOT"
docker push "$REPO:$TAG"
echo "pushed $REPO:$TAG -> terraform apply -var image_tag=$TAG"
