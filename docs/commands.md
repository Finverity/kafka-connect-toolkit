# Commands

```text
kafka-connect-toolkit [command] [options]
kct [command] [options]            # same binary
```

Both styles work: a subcommand (`kafka-connect-toolkit sync`) or the legacy flag
(`kafka-connect-toolkit --sync`). Without either, the command is `init`. An unknown command fails
with the list of known ones.

## Global options

| Option                      | Default       | Meaning                                                               |
| --------------------------- | ------------- | --------------------------------------------------------------------- |
| `-c`, `--configFile <file>` | `config.yaml` | Root YAML file, relative to the working directory.                    |
| `--env-file <file>`         |               | Loads variables from the file. Repeatable. A missing file is ignored. |
| `-d`, `--debug`             | `false`       | Debug logging (also prints stack traces of errors).                   |
| `-h`, `--help`              |               | Usage.                                                                |

Environment loading order: `.env` of the working directory (if present), then each `--env-file` in
the order given. No file overrides a variable that is already set, so the real environment wins over
`.env`, and `.env` wins over `--env-file`.

Every command loads the configuration and the credentials first, so a broken configuration fails
every command. `status` and `remove` still run when credentials cannot be loaded.

## Exit codes

| Code | Meaning                                                                                                        |
| ---- | -------------------------------------------------------------------------------------------------------------- |
| `0`  | Success. Also a converged `plan`, and a `doctor` verdict made of transient issues only (without `--strict`).   |
| `1`  | Error (configuration, credentials, unreachable Connect, …), a `plan` with pending changes, a failed `prepare`. |
| `2`  | `doctor`: CDC unhealthy.                                                                                       |

Per-connector failures of `sync`, `init`, `stop`, `resume` and `remove` are logged and counted in
the summary (`failed`) but do not change the exit code; check the summary in automation.

## init

Creates every configured connector Kafka Connect does not have yet. Existing connectors are left
untouched — no update, no delete. Use `sync` for anything beyond a first bootstrap.

```bash
kafka-connect-toolkit -c config.yaml
kafka-connect-toolkit init -c config.yaml
```

## sync

Converges Kafka Connect on the configuration:

1. Reads every registered connector (status and configuration).
2. Renders every configured connector (sources first, then sinks).
3. For each configured connector:
   - **missing** → created, then waits up to 30 s for RUNNING (a timeout is a warning). A new sink
     triggers a [snapshot signal](snapshots.md) for its source table;
   - **different** → updated (`PUT /connectors/<name>/config`). A sink whose column list grew
     triggers a snapshot signal. A connector that was PAUSED stays paused; its RUNNING check is
     left to `resume`;
   - **identical** → untouched. The comparison ignores `name`, `connector.class` and key order.
4. Registered connectors absent from the configuration are deleted according to `--prune`.

| Option                       | Default   | Meaning                                                                                              |
| ---------------------------- | --------- | ---------------------------------------------------------------------------------------------------- |
| `--prune project\|all\|none` | `project` | `project`: delete only connectors named `<project_name>-…`; `all`: delete any; `none`: never delete. |
| `--dry-run`                  | `false`   | Report only; same as `plan`.                                                                         |

Writes are spaced 300 ms apart (each write can trigger a Connect rebalance); reads 50 ms apart.

The run ends with a summary:

```json
{
  "total": 2,
  "created": 0,
  "updated": 1,
  "removed": 0,
  "unchanged": 1,
  "failed": 0,
  "snapshots": { "triggered": 1, "skipped": 0 }
}
```

and a snapshot summary listing each triggered signal (connector, service, table, reason, signal id)
and each skipped one with its reason.

## plan

`sync` without writes: lists what would be created, updated or removed, and for each update the
properties that differ (`key: old → new`; values of keys containing `password`, `secret` or `jaas`
are printed as `****`). Exit code `1` when anything would change, `0` when converged.

```bash
kafka-connect-toolkit plan -c config.yaml
kafka-connect-toolkit sync --dry-run -c config.yaml     # same
kafka-connect-toolkit --sync --dry-run -c config.yaml   # same
```

`plan` reads the cluster, so it needs network access to Kafka Connect and the credentials that
render the configuration.

## render

Prints the connectors the configuration defines, as the JSON array that would be sent to Kafka
Connect, without contacting Kafka Connect. Useful for review, diffs between environments and tests.

| Option                  | Meaning                                                       |
| ----------------------- | ------------------------------------------------------------- |
| `-o`, `--output <file>` | Writes the JSON to the file instead of standard output.       |
| `--show-secrets`        | Prints passwords and JAAS lines; masked as `****` by default. |

When printing to standard output, logging drops to `error` so the output stays valid JSON
(`-d` overrides that). Sinks with an invalid `data_sharing` entry are left out (the error is logged).

```bash
kafka-connect-toolkit render -c config.yaml | jq '.[].name'
```

## status

Lists every connector registered on the cluster with its state and task states. It reports the whole
cluster, not only the connectors of this configuration.

```text
quickstart-sink-customers-from-orders_service-to-billing_service: RUNNING (Tasks: RUNNING, RUNNING)
quickstart-source-orders_service-all-events: RUNNING (Tasks: RUNNING)
```

## stop

Pauses **every** connector registered on the cluster (`PUT /connectors/<name>/pause`). Replication
slots are kept, so PostgreSQL retains WAL until the connectors resume — keep the pause short (see
[doctor](doctor.md)). Pausing is not a restart and does not snapshot.

Aliases: `stopAll`, `stop-all`, `--stop`, `--stopAll`.

## resume

Resumes every connector registered on the cluster, then waits up to 30 s in total (one budget shared
by all connectors) for each connector and its tasks to be RUNNING. Stragglers are reported in one
warning; the command never fails because of them — a connector that stays FAILED needs a decision
(see `doctor`).

Aliases: `resumeAll`, `resume-all`, `--resume`, `--resumeAll`.

## remove

> **Destructive.** Deletes **every connector registered on the cluster**, including connectors that
> other projects or tools registered. To delete only the connectors this configuration no longer
> defines, remove them from the YAML and run `sync`.

Connect keeps the offsets of a deleted connector: recreating it under the same name resumes where it
stopped. Replication slots and publications stay in PostgreSQL until dropped.

Aliases: `removeAll`, `remove-all`, `-r`, `--removeAll`.

## doctor

Audits Debezium CDC health and, with `--repair`, fixes what can be fixed automatically. Details in
[doctor.md](doctor.md).

| Option            | Meaning                                                              |
| ----------------- | -------------------------------------------------------------------- |
| `--repair`        | Apply the repair plan, then verify the recovery.                     |
| `--strict`        | Exit `2` on any unhealthy verdict, transient ones included.          |
| `--resume-paused` | With `--repair`: also resume PAUSED connectors (skipped by default). |

## prepare

For every service with a source connector, connects to its database (as `CLI_DB_HOST` /
`CLI_DB_PORT` when set, else as Kafka Connect does) and runs, idempotently:

```sql
CREATE TABLE IF NOT EXISTS <schema>.debezium_heartbeat (id SERIAL PRIMARY KEY, last_heartbeat TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now());
INSERT INTO <schema>.debezium_heartbeat (id, last_heartbeat) VALUES (1, now()) ON CONFLICT (id) DO NOTHING;
CREATE TABLE IF NOT EXISTS <schema>.debezium_signal_<service> (id VARCHAR(42) PRIMARY KEY, type VARCHAR(32) NOT NULL, data TEXT NULL);
```

It warns when `SHOW wal_level` is not `logical` (changing it needs a PostgreSQL restart). A service
whose database cannot be prepared is logged and makes the command exit `1`; the others are still
prepared. `DB_SSL=true` connects over TLS (`DB_SSL_REJECT_UNAUTHORIZED=true` verifies the
certificate).

If your application already creates these tables in its migrations, you do not need `prepare`.
