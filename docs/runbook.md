# Runbook: insurance claims pipeline

One section per alert (`observability/prometheus/alerts.yml`; each alert links to its
anchor here), then the procedures that are not alerts. Commands are for the local Docker
stack. On AWS the equivalents are the MSK/Managed Flink consoles and CloudWatch.

**Where to look:** Grafana <http://localhost:3000> (dashboard *Insurance claims pipeline*),
Prometheus alerts <http://localhost:9090/alerts>, Flink UI <http://localhost:8081>, Redpanda
Console <http://localhost:8080>.

**On AWS** (infra/README.md), the CloudWatch alarms `claims-dev-<AlertName>` carry the
same names, so the sections below apply. They notify the `claims-dev-alerts` SNS topic.
RuleHitRateAnomaly has no CloudWatch twin; use the custom metric `rule_hits` per `rule_id`.

| Local | AWS |
|---|---|
| Flink UI, `flink list` | Managed Flink console → *Open Apache Flink dashboard*; `aws kinesisanalyticsv2 describe-application --application-name claims-dev` |
| `docker compose logs taskmanager` | `aws logs tail /aws/kinesis-analytics/claims-dev --since 30m` |
| `rpk group describe claims-rules` | CloudWatch `AWS/Kafka` `MaxOffsetLag` (Consumer Group = claims-rules) |
| restart from checkpoint | `aws kinesisanalyticsv2 start-application ... RESTORE_FROM_LATEST_SNAPSHOT` (default in Terraform) |
| tools container | `infra/scripts/run_task.sh <command>` |
| `make lake` | `infra/scripts/run_lake.sh` |

```bash
docker compose exec jobmanager flink list                         # running jobs
docker compose logs --tail=200 taskmanager                        # task errors
docker compose exec redpanda rpk group describe claims-rules      # source lag per partition
docker compose exec redpanda rpk topic consume insurance.events.dlq -n 5 -o -5
```

---

## ClaimsJobNotRunning
**Meaning.** No running Flink job. Nothing is validated or alerted, and raw events pile up
in Kafka (they are not lost while within retention).
**Check.** `flink list`, the Flink UI → *Completed Jobs* → *Exceptions*, and the
JobManager logs.
**Fix.**
1. If it failed after exhausting its restarts, fix the cause first (see
   *ClaimsJobRestarting*).
2. Resume from the last retained checkpoint, so state (dedup, policy snapshots, buffers)
   is kept. Starting from scratch with an empty state would re-alert on events already
   processed:
   ```bash
   docker compose exec jobmanager ls /flink-data/checkpoints/<job-id>/   # latest chk-N
   docker compose exec jobmanager flink run -s /flink-data/checkpoints/<job-id>/chk-N \
       -d -py /opt/app/flink_jobs/claims_job.py
   ```
3. Only if there is no usable checkpoint: `make submit`. It resumes from committed
   offsets, but dedup and policy state are empty, so expect duplicate alerts for events
   inside the last checkpoint interval.

## ClaimsJobRestarting
**Meaning.** The job restarted in the last 10 minutes. Each restart replays from the last
checkpoint, and outputs stall until the next one.
**Check.** Flink UI → *Exceptions*. Typical causes:
- `NoClassDefFoundError` from a missing connector or codec jar (e.g. `zstd-jni`; ADR 0003);
- Schema Registry unreachable (the decoder fails the task on purpose; see *Registry down*);
- `rules.yaml` invalid after a deploy (fails at `open()`);
- out of memory in the Python workers.

**Fix.** Address the cause. A restart loop does not heal itself: the fixed-delay strategy
gives up after 10 attempts and the job ends `FAILED` (→ *ClaimsJobNotRunning*).

## CheckpointsFailing
**Meaning.** Two or more checkpoints failed in 10 minutes. Exactly-once sinks commit their
Kafka transactions on checkpoint, so **outputs stop being visible** to `read_committed`
consumers (Spark Bronze) even if the job looks healthy.
**Check.** Flink UI → *Checkpoints* → *History* (failure message). One failure at job
start is normal: the first checkpoint can trigger before every Python worker is up.
**Fix.**
- Timeouts: look at *Backpressure* and *Checkpoint duration*, then add resources or
  parallelism.
- Storage errors: check `/flink-data` (S3 permissions on AWS).
- Transaction errors: `transaction.timeout.ms` (10 min) must stay below the broker
  maximum (Redpanda: 15 min).

## CheckpointsSlow
**Meaning.** The last checkpoint took more than 1 minute. Output latency to the lake grows
with it.
**Fix.** Usually backpressure, or state growing. Check state size per operator (Flink UI
→ *Checkpoints* → *Details*). In production use RocksDB with incremental checkpoints and
unaligned checkpoints under backpressure.

## BackpressureSustained
**Meaning.** A task spent more than 50% of the time backpressured for 5 minutes, so the
operator after it is the bottleneck.
**Check.** Grafana *Backpressure*, and Flink UI → the task → *BackPressure* /
*Flame Graph*. The Python operators (parse, rules) are the usual suspects.
**Fix.** Raise parallelism (≤ partitions) or give TaskManagers more slots/CPU. If Python
UDF overhead dominates, port Parse/Dedup to Java or SQL (ADR 0003).

## ConsumerLagHigh
**Meaning.** More than 50k records pending on `insurance.events.raw`, so alerts are late
by that much.
**Check.** Grafana *Consumer lag* and *Throughput*, plus
`rpk group describe claims-rules`. One partition lagging means a hot key or a stuck
subtask; all partitions lagging means not enough capacity, or the job is down.
**Fix.** See *BackpressureSustained*. After an outage, lag drains by itself: watch that it
trends down. Watermarks are per partition, so catch-up does not create false late events
(ADR 0003).

## DlqRateHigh
**Meaning.** More than 1% of incoming records go to the DLQ.
**Check.** Grafana *DLQ by reason* tells which bug it is:
| reason | likely cause |
|---|---|
| `not_confluent_avro` | a producer is not using the Avro serializer (JSON, plain bytes) |
| `unknown_schema_id` | a producer registered its schema in another registry/env |
| `avro_decode_error` | a producer wrote with an incompatible schema (registry check bypassed) |
| `negative_amount`, `invalid_policy_period`, `payload_type_mismatch` | an upstream business bug |

Sample records: `rpk topic consume insurance.events.dlq -n 5 -o -5`. Each record carries
partition/offset, the key and the raw bytes.
**Fix.** Fix the producer, then [replay the DLQ](#replaying-the-dlq).

## RuleHitRateAnomaly
**Meaning.** A rule fires at more than 3× its recent baseline. This is more often a rule
bug or an upstream data change (a new product with bigger amounts, a timezone shift in
dates) than a fraud wave.
**Check.** Grafana *Alerts by rule*, then sample the alerts of that rule in Redpanda
Console (`failed_rules[].reason` and `metadata`).
**Fix.**
- Data change: adjust the rule parameters in `rules_engine/config/rules.yaml`, bump the
  `version`, and redeploy with a savepoint.
- Rule bug: roll back to the previous rules version. Alerts store `rule_version`, so the
  bad ones can be identified downstream.

## LateEventsHigh
**Meaning.** More than 5% of events arrive behind the watermark (more than 60 minutes of
event time late). They are still processed, but stateful rules saw them out of order.
**Check.** The `insurance.events.late` topic (`behind_watermark_ms`), and which producer
or partition they come from.
**Fix.**
- A producer replaying or buffering data: expected during the replay; otherwise fix it.
- Timestamps in the future on some partition push its watermark ahead. Enforce
  `log.message.timestamp.after.max.ms` on the broker (KIP-937).
- A structural change in lateness: raise the bound in the job
  (`--out-of-orderness-minutes`), at the cost of latency.

---

## Procedures

### Replaying the DLQ
After the upstream bug is fixed:
```bash
make dlq-replay            # dry run: triage per reason + exports review/drop sets to data/dlq/
make dlq-replay APPLY=1    # re-produce repairable records to insurance.events.raw
```
- `repair`: JSON events from a misconfigured producer, converted to the Avro contract and
  revalidated.
- `retry`: unknown schema id; the bytes are re-sent as they are.
- `review`: semantic errors that need a business decision (`data/dlq/review.jsonl`).
- `drop`: unreadable bytes (`data/dlq/drop.jsonl`).

Running it twice is safe: replayed events keep their `event_id`, so Flink dedup absorbs a
second replay. Replayed events arrive behind the watermark and show up as `is_late` plus a
copy in the `late` topic. That is expected.

### Data quality failed (`make dq` exits 1)
`make sql Q="SELECT * FROM quality_results ORDER BY run_ts DESC LIMIT 30"` shows the
history. An `error` check means consumers of Gold should not trust this build:
- keep serving the previous Gold version (Delta time travel);
- find the offending rows with the check's SQL (each check is one `count(*)`; drop the
  `count` to list rows);
- fix upstream, then rebuild with `make lake`.

The `warn` check `no_future_dated_events` fires in the demo **by design**: the generator
simulates the whole of 2026, so events after today are future-dated.

### Lake stream fails with "Some data may have been lost ... offset was changed"
Spark's Kafka checkpoint points at offsets that no longer exist. Either the topic was
deleted and re-created (in the local demo: the stack was recreated but the `lake` volume
was kept), or retention expired before the data was ingested.
- **Demo:** `make down` (it removes the lake volume too), then `make demo`.
- **Production:** never auto-skip. Find out whether data was really lost (retention vs
  lag history), backfill Bronze from the source if needed, and only then reset the
  checkpoint or start the query with explicit `startingOffsets`.

### Upgrading the Flink job (code or rules)
```bash
docker compose exec jobmanager flink stop --savepointPath /flink-data/savepoints <job-id>
docker compose build && docker compose up -d jobmanager taskmanager
docker compose exec jobmanager flink run -s /flink-data/savepoints/savepoint-xxxx \
    -d -py /opt/app/flink_jobs/claims_job.py
```
- Operator `uid`s are stable, so state maps back after the upgrade.
- A change to the `PolicyState` dataclass needs a migration (state is pickled).
- New rules apply going forward, and `rule_version` tells old decisions from new ones.

### Schema Registry down
The job **fails on purpose** when it cannot fetch a writer schema, and restarts from the
checkpoint. Sending those records to the DLQ would silently drop good data during an
outage. Decoders cache schemas, so only new schema ids are affected. Restore the registry;
the job catches up by itself.
