# CDC doctor

`doctor` audits the health of Debezium CDC; `doctor --repair` recovers from the failures that
Debezium and Kafka Connect cannot heal on their own — above all an **invalidated replication slot**.

```bash
kafka-connect-toolkit doctor                              # audit only
kafka-connect-toolkit doctor --repair                     # audit, repair, verify
kafka-connect-toolkit doctor --strict                     # exit 2 on transient issues too
kafka-connect-toolkit doctor --repair --resume-paused     # also resume PAUSED connectors
kafka-connect-toolkit --doctor                            # legacy flag (also --dr)
```

## The failure it exists for

1. The Kafka Connect worker goes down or cannot boot — scaled to zero, crash-looping, or refusing to
   start because one of its internal topics drifted from `cleanup.policy=compact`.
2. While no connector is attached, PostgreSQL keeps WAL for every replication slot, and the slot lag
   grows.
3. Once a slot needs more than `max_slot_wal_keep_size`, PostgreSQL **invalidates** it:
   `wal_status` becomes `lost` and `restart_lsn` `NULL`.
4. When the worker is back, the source task loops on `Cannot obtain valid replication slot` and
   fails with `Unable to obtain valid replication slot`. Debezium never drops or recreates an
   invalidated slot, so restarts and redeploys do not help.

The fix is to drop the slot and restart the connector, which recreates the slot and — with
`snapshot.mode=when_needed` — re-snapshots the captured tables. The doctor does exactly that, and
only when it is safe.

## What it checks

| Layer                               | Facts                                                                                                                      | Issues                                                                                                                               |
| ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| PostgreSQL, per source database     | `pg_replication_slots` (`active`, `wal_status`, `restart_lsn`, lag), age of `debezium_heartbeat`, `max_slot_wal_keep_size` | `slot_lost`, `slot_lost_but_active`, `slot_missing`, `slot_inactive`, `heartbeat_stale`, `heartbeat_table_missing`, `db_unreachable` |
| Kafka Connect REST, every connector | connector and task state                                                                                                   | `connector_missing`, `connector_unreadable`, `connector_paused`, `connector_failed`, `task_failed`                                   |
| Kafka admin                         | `cleanup.policy` of the Connect internal topics                                                                            | `topic_policy_drift`, `topic_missing`                                                                                                |

The source database is reached with the connector's own credentials, at `CLI_DB_HOST` /
`CLI_DB_PORT` when set. The internal topics are those of `KAFKA_CONNECT_INTERNAL_TOPICS` (default
Kafka's stock `connect-configs,connect-offsets,connect-status`); set it to the
`CONFIG_STORAGE_TOPIC`, `OFFSET_STORAGE_TOPIC` and `STATUS_STORAGE_TOPIC` of your worker. Without a
broker address (`KAFKA_URL` / `CLI_KAFKA_URL`) the topic check is skipped, not failed.

### Diagnosis rules

| Situation                                   | Verdict                            | Repair action                                                                                                                                   |
| ------------------------------------------- | ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| Slot lost, not active                       | `slot_lost`                        | `drop_slot`, then `restart_connector` (unless the connector is paused)                                                                          |
| Slot lost but still active                  | `slot_lost_but_active`             | none — an active slot is never dropped                                                                                                          |
| Slot missing or inactive, heartbeat fresh   | `slot_missing` / `slot_inactive`   | none — transient (a deploy is tearing connectors down)                                                                                          |
| Slot missing or inactive, heartbeat stale   | + `heartbeat_stale`                | `restart_connector`                                                                                                                             |
| Slot active, tasks running, heartbeat stale | `heartbeat_stale`                  | none by default — a long initial snapshot looks the same; set `DEBEZIUM_DOCTOR_STALE_ACTIVE_RESTART_MINUTES` to restart after that many minutes |
| Connector or task FAILED (source or sink)   | `connector_failed` / `task_failed` | `restart_connector`                                                                                                                             |
| Connector PAUSED                            | `connector_paused`                 | `resume_connector`, only with `--resume-paused`                                                                                                 |
| Connector not registered                    | `connector_missing`                | `sync_connector` — reported, never executed: run `sync`                                                                                         |
| Internal topic not `compact`                | `topic_policy_drift`               | `compact_topic`                                                                                                                                 |
| Internal topic absent                       | `topic_missing`                    | none — usually `KAFKA_CONNECT_INTERNAL_TOPICS` does not name your worker's topics                                                               |

PAUSED is the one state an operator sets on purpose (for example around migrations), so the doctor
does not resume connectors unless asked.

## What `--repair` does

In order:

0. **Pre-flight**, only when the Connect REST API does not answer. A worker whose internal topics
   drifted exits on boot, so its REST API never comes up. If the topics drifted, the doctor compacts
   them through the Kafka admin API and waits up to `DEBEZIUM_DOCTOR_CONNECT_RECOVERY_TIMEOUT_MS`
   (default 15 min, polling every 15 s) for the worker to come back — your orchestrator must restart
   it. Without drift, or in audit mode, an unreachable Connect fails the run at once
   (`Kafka Connect REST API is not reachable`).
1. `cleanup.policy=compact` on drifted internal topics; other topic-level overrides are kept.
2. `pg_drop_replication_slot()` for every lost, inactive slot.
3. `PUT /connectors/<name>/resume` for paused connectors — only with `--resume-paused`.
4. `POST /connectors/<name>/restart?includeTasks=true&onlyFailed=false` for every connector that
   needs it.
5. **Verification**: re-audits until every repaired connector is healthy (sources: an active slot
   and RUNNING tasks) or `DEBEZIUM_DOCTOR_VERIFY_TIMEOUT_MS` (default 240 s) passes. The heartbeat
   only resumes after a snapshot finishes, so it is reported but not required.

> A restart after a dropped slot **re-snapshots the service**: every row of every captured table is
> re-emitted. Sinks upsert, so replicas stay correct, but expect load on the source database, Kafka
> and every consumer of those topics.

## Exit codes

| Code | Meaning                                                                                                                       |
| ---- | ----------------------------------------------------------------------------------------------------------------------------- |
| `0`  | Healthy. Also a verdict made only of transient issues (`slot_inactive`, or `slot_missing` with no action), unless `--strict`. |
| `2`  | Unhealthy. With `--repair`, the exit code follows the verification: `0` when recovered, `2` when not.                         |
| `1`  | The doctor itself failed (configuration, credentials, unreachable Connect without a pre-flight fix).                          |

## Output and report

Each connector is logged with a tag — `[OK]` or `[UNHEALTHY]` — and each internal topic with
`[TOPIC]`, followed by a summary:

```json
{
  "healthy": true,
  "totalSources": 1,
  "totalSinks": 1,
  "unhealthySources": 0,
  "unhealthySinks": 0,
  "topicsHealthy": true,
  "plannedActions": 0,
  "nonTransientIssues": 0,
  "transientOnly": false
}
```

With `DEBEZIUM_DOCTOR_REPORT=<path>` the full result is written as JSON: `operation`, `mode`
(`check` or `repair`), `strict`, `healthy`, `exitCode`, `environment`, `summary`, `audit` (per
connector and per topic), `repair` (actions executed, skipped and failed) and `verification`.
Publish it as a CI artifact or render it in a job summary.

## Running it on a schedule

```yaml
# .github/workflows/cdc-doctor.yml
on:
  schedule: [{ cron: '*/30 * * * *' }]
  workflow_dispatch:
    inputs:
      repair: { type: boolean, default: false }
jobs:
  doctor:
    runs-on: [self-hosted] # a runner that reaches the database and Kafka Connect
    concurrency: { group: cdc-${{ github.ref }}, cancel-in-progress: false } # never overlap a deploy's sync
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with: { node-version: 22 }
      - run: npm ci
      - run: npx kafka-connect-toolkit doctor ${{ inputs.repair && '--repair' || '' }} -c config.yaml
        env:
          NODE_ENV: production
          SECRET_PROVIDER: aws
          KAFKA_CONNECT_SECRET: myapp/kafka-connect
          DB_CONFIG_SECRET_PREFIX: myapp/db
          DEBEZIUM_DOCTOR_REPORT: doctor-report.json
      - uses: actions/upload-artifact@v4
        if: always()
        with: { name: doctor-report, path: doctor-report.json }
```

Guidelines:

- Share a concurrency group with your deploy pipeline so a repair never runs while `sync` is
  changing connectors. If a repair is interrupted between dropping a slot and restarting the
  connector, run it again: it then sees `slot_missing` with a failed task and restarts.
- Do not run `--repair --resume-paused` while a migration has paused the connectors on purpose.
- Alert on the exit code, and act **before** a slot is invalidated: a growing slot lag with an
  inactive slot means the worker is down.

## Reading the symptoms

| What you see                                              | Meaning                                              | Doctor verdict                                |
| --------------------------------------------------------- | ---------------------------------------------------- | --------------------------------------------- |
| Heartbeat fresh, slot inactive, small lag                 | a deploy is restarting connectors; clears in minutes | `slot_inactive`, no action                    |
| Heartbeat stale, slot inactive, lag growing               | worker down — fix it before the slot is invalidated  | `slot_inactive` + `heartbeat_stale` → restart |
| Heartbeat stale, `restart_lsn` NULL / `wal_status = lost` | slot invalidated; only drop + re-snapshot recovers   | `slot_lost` → drop + restart                  |
| Heartbeat stale, slot active, tasks RUNNING               | long snapshot in progress, or a wedged connector     | `heartbeat_stale`, no action (opt-in restart) |
| `relation "debezium_heartbeat" does not exist`            | database never prepared                              | `heartbeat_table_missing` → run `prepare`     |
| No slot and no connector                                  | never synced                                         | `connector_missing` → run `sync`              |

## Environment

| Variable                                       | Default                                          | Purpose                                                         |
| ---------------------------------------------- | ------------------------------------------------ | --------------------------------------------------------------- |
| `DEBEZIUM_HEARTBEAT_THRESHOLD_MINUTES`         | `15`                                             | Heartbeat age that counts as stale.                             |
| `DEBEZIUM_DOCTOR_STALE_ACTIVE_RESTART_MINUTES` | off                                              | Opt-in restart of an active source with a stale heartbeat.      |
| `DEBEZIUM_DOCTOR_VERIFY_TIMEOUT_MS`            | `240000`                                         | Verification wait after a repair.                               |
| `DEBEZIUM_DOCTOR_CONNECT_RECOVERY_TIMEOUT_MS`  | `900000`                                         | Pre-flight wait for the Connect REST API.                       |
| `KAFKA_CONNECT_INTERNAL_TOPICS`                | `connect-configs,connect-offsets,connect-status` | Internal topics to check (comma-separated).                     |
| `DEBEZIUM_DOCTOR_REPORT`                       |                                                  | Write the JSON report to this path.                             |
| `CLI_DB_HOST`, `CLI_DB_PORT`, `CLI_KAFKA_URL`  |                                                  | Where this process reaches the database and the brokers.        |
| `DB_SSL`, `DB_CONNECTION_WITH_NO_SSL`          | TLS outside `NODE_ENV=local`                     | TLS for the doctor's database connections.                      |
| `DB_SSL_REJECT_UNAUTHORIZED`                   | `false`                                          | `true` verifies the certificate (CA via `NODE_EXTRA_CA_CERTS`). |
