#!/usr/bin/env bash
# Exactly-once under failure: kill -9 the TaskManager while events are flowing, let Flink
# restore from the last checkpoint, then verify outputs against the ground truth.
# Expects a fresh stack with the job running:  make down up submit && make chaos
set -euo pipefail
KILL_AFTER_S="${KILL_AFTER_S:-20}"
RATE="${RATE:-150}"

echo "== producing at ${RATE} ev/s in the background"
make produce RATE="${RATE}" > /tmp/chaos-produce.log 2>&1 &
PRODUCER=$!

sleep "${KILL_AFTER_S}"
echo "== kill -9 taskmanager ($(date +%T)), mid-stream"
docker compose kill -s SIGKILL taskmanager
sleep 3
docker compose up -d taskmanager

wait "${PRODUCER}"
echo "== producer done; job restores from the last completed checkpoint and catches up"
make verify
