# Troubleshooting

Start with `-d` (debug logging, stack traces) and `render` (what the toolkit would send). The Kafka
Connect REST API tells you the rest:

```bash
URL=http://localhost:8083
curl -s $URL/connectors?expand=status | jq                     # every connector and task state
curl -s $URL/connectors/<name>/status | jq '.tasks[].trace'    # the stack trace of a failed task
curl -s -X POST "$URL/connectors/<name>/restart?includeTasks=true&onlyFailed=false"   # a real restart
```

The stored connector configuration (`GET /connectors/<name>/config`) contains database and Kafka
passwords in plain text — do not paste it into issues or chats; use `render` (masked) instead.

## Configuration and credentials

| Error                                                                                  | Cause and fix                                                                                                        |
| -------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `Configuration file not found: …` / `Configuration directory not found: …`             | `-c` is relative to the working directory (or the wrapper's `baseDir`); includes are relative to the including file. |
| `connectors configuration is required`                                                 | The root file has neither `services:` nor `connectors:`.                                                             |
| `tables must be a non-empty array for connector …`                                     | A service with `connector_name` needs `tables`.                                                                      |
| `column_exclude_list entry "…" … must be table.column` / `names a table not in tables` | Use `table.column` (no schema) with a table from `tables`.                                                           |
| `<name> is not defined` (EJS)                                                          | A template variable is not set — for example a `kafka_ssl_*` value in env mode. Guard it with `typeof`.              |
| `No database credentials found for service …`                                          | Informational when no `DB_CONFIG_*` / database secret matches the `db_name`: the `kafka_connect` section applies.    |
| `Unsupported secret provider: "…"`                                                     | Typo in `SECRET_PROVIDER`, or a custom provider not registered (only possible from code).                            |
| `Unsupported SASL mechanism: …`                                                        | `KAFKA_SASL_MECHANISM` must be `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`.                                          |
| Values from `--env-file` are ignored                                                   | A variable already set in the environment or in `.env` wins; a missing `--env-file` is silently skipped.             |
| Wrong connector names after a deploy                                                   | `PROJECT_NAME` differs between environments or runs; every name derives from it.                                     |

## Source connectors

| Symptom                                                                        | Cause and fix                                                                                                                                                                                                                           |
| ------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `logical decoding requires wal_level >= logical`                               | Set `wal_level=logical` and restart PostgreSQL (`prepare` warns about it).                                                                                                                                                              |
| `must be superuser or replication role to start walsender`                     | The connector user needs `REPLICATION` (`DEBEZIUM_DB_USERNAME`, or `master_path` in secret-store mode).                                                                                                                                 |
| `must be owner of table …`                                                     | The publication is created in `filtered` mode and replica identity is set to `FULL`: the user must own the captured tables, or create the publication yourself and set `publication.autocreate.mode` via `custom_connector_properties`. |
| `relation "<schema>.debezium_heartbeat" does not exist` / signal table missing | Run `prepare`, or create the tables in your migrations.                                                                                                                                                                                 |
| `Unable to obtain valid replication slot`                                      | The slot was invalidated (`wal_status = lost`). Run `doctor --repair`.                                                                                                                                                                  |
| `replication slot "…" is active for PID …`                                     | Another connector (often an old name after a rename) holds the slot. Delete the stale connector.                                                                                                                                        |
| WAL / disk keeps growing                                                       | An inactive slot of a paused, failed or deleted connector. Resume or fix the connector, or drop the slot.                                                                                                                               |
| Heartbeat stale, slot active, nothing failed                                   | Usually a long initial snapshot. Check the connector log; see `DEBEZIUM_DOCTOR_STALE_ACTIVE_RESTART_MINUTES`.                                                                                                                           |
| A column is still captured despite `column_exclude_list`                       | Check `render`: the schema-qualified entry must match the table's real schema (see `schema`, `DB_SCHEMA`).                                                                                                                              |

## Sink connectors

| Symptom                                                                  | Cause and fix                                                                                                                                                         |
| ------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `relation "…" does not exist`                                            | Sinks never create tables. Create the replica table (with a primary key on the upsert key) first.                                                                     |
| `column "…" of relation "…" does not exist`                              | The replica lacks a column listed in `columns`; add it in a migration, then `sync`.                                                                                   |
| Replica stays empty after `sync`                                         | Look at the snapshot summary: a `skipped` signal (see [snapshots.md](snapshots.md#when-the-automatic-signal-does-not-happen)) means no backfill ran; send it by hand. |
| Records in `<sink>-dlq`                                                  | Rows the sink could not write; the `dlq.context.*` headers carry the exception.                                                                                       |
| `Connector configuration is invalid … fields.whitelist`                  | The Debezium JDBC sink is in use: set `JDBC_SINK_CONNECTOR_CLASS=io.debezium.connector.jdbc.JdbcSinkConnector`.                                                       |
| `Failed to find any class that implements Connector … JdbcSinkConnector` | The JDBC sink plugin is not installed on the Connect worker, or the class does not match the image.                                                                   |

## Kafka and Kafka Connect

| Symptom                                                                   | Cause and fix                                                                                                                          |
| ------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `connect ECONNREFUSED …:8083` / `Kafka Connect REST API is not reachable` | `KAFKA_CONNECT_URL` is wrong or the worker is down. If the worker crash-loops on an internal topic policy, `doctor --repair` fixes it. |
| `… override … is not allowed` on create                                   | The worker forbids client overrides: set `connector.client.config.override.policy=All`.                                                |
| SASL authentication failures                                              | Check `ENABLE_KAFKA_SASL`, the mechanism, `KAFKA_SECURITY_PROTOCOL`; trust store paths are paths **on the Connect worker**.            |
| Doctor reports `topic_missing` for every internal topic                   | `KAFKA_CONNECT_INTERNAL_TOPICS` does not name your worker's storage topics.                                                            |
| Doctor cannot reach brokers                                               | It uses `KAFKA_URL` as Connect sees it; set `CLI_KAFKA_URL` to the address reachable from the CLI.                                     |

## Docker and local development

Kafka Connect in Docker reaches PostgreSQL and Kafka under service names (`postgres`, `kafka`) that
the host cannot resolve. Keep those in `DB_HOST` / `KAFKA_URL` (they go into the connectors) and set
the host-side addresses for the CLI:

```bash
DB_HOST=postgres          # Connect → database
KAFKA_URL=kafka:29092     # Connect → brokers
CLI_DB_HOST=localhost     # CLI → database (signals, prepare, doctor)
CLI_DB_PORT=25432
CLI_KAFKA_URL=localhost:29192
```

Without them, snapshot signals are skipped with `getaddrinfo ENOTFOUND postgres` and the doctor
reports `db_unreachable`.

## Still stuck

Open an [issue](https://github.com/Finverity/kafka-connect-toolkit/issues/new/choose) with the
command, the toolkit, Kafka Connect, Debezium and PostgreSQL versions, the `render` output of the
affected connector (masked — never with `--show-secrets`) and the log with `-d`.
