# Configuration

The configuration is YAML. It names the Kafka Connect endpoint, default settings and one entry per
**service** — one logical database. Credentials never belong in it: they are injected through
[EJS templates](#templates) from the environment or a [secret provider](secret-providers.md).

- [File layout](#file-layout)
- [Templates](#templates)
- [Base settings](#base-settings)
- [Services](#services)
- [`data_sharing` (sinks)](#data_sharing-sinks)
- [Naming](#naming)
- [Schemas and physical databases](#schemas-and-physical-databases)
- [Database connection precedence](#database-connection-precedence)
- [Connector profiles](#connector-profiles)
- [What the toolkit sets on connectors](#what-the-toolkit-sets-on-connectors)
- [Validation](#validation)

## File layout

The root file (`-c`, default `config.yaml`) holds:

- the base settings, either at the root or under `base:`;
- the services under `services:` (or `connectors:`).

Two tags compose files. Paths are relative to the file that contains the tag; a missing file or
directory is an error.

| Tag                  | Result                                                                                                                                                 |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `!include <file>`    | The parsed content of the file.                                                                                                                        |
| `!include_dir <dir>` | The top-level keys of every `*.yaml` / `*.yml` file in the directory, merged in file-name order (a later file wins on a duplicate key). Not recursive. |

Common layouts:

```yaml
# 1. everything in one directory
base: !include base.yaml
services: !include_dir services
```

```yaml
# 2. explicit list — a file may start with the service key, or hold the service body only
base: !include base.yaml
services:
  orders_service: !include services/orders.yaml # file starts with `orders_service:` → unwrapped
  billing_service:
    db_name: billing # inline
```

```yaml
# 3. single file
kafka_connect:
  kafka_connect_url: <%= kafka_connect_url %>
services:
  orders_service:
    db_name: orders
    connector_name: orders-source
    tables: [customers]
```

A service entry is recognised by its `db_name`. An entry without `db_name` whose values are all
mappings is treated as a map of services (that is how a file starting with the service key is
unwrapped).

## Templates

Each file is rendered with [EJS](https://ejs.co/) **before** it is parsed as YAML, so `<%= name %>`
can appear anywhere — values, keys, even inside included files. The variables are the application
credentials:

| Variable                                                                          | Source in env mode                                                                     |
| --------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `project_name`                                                                    | `PROJECT_NAME` (default `app`)                                                         |
| `kafka_connect_url`                                                               | `KAFKA_CONNECT_URL` (default `http://localhost:8083`)                                  |
| `base_db_host`, `base_db_port`                                                    | `DB_HOST` / `BASE_DB_HOST`, `DB_PORT` / `BASE_DB_PORT`                                 |
| `base_db_username`, `base_db_password`                                            | `DEBEZIUM_DB_USERNAME` / `DB_USERNAME`, `DEBEZIUM_DB_PASSWORD` / `DB_PASSWORD`         |
| `kafka_url`                                                                       | `KAFKA_URL`                                                                            |
| `enable_kafka_sasl`, `kafka_sasl_mechanism`, `kafka_security_protocol`            | `ENABLE_KAFKA_SASL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SECURITY_PROTOCOL`                 |
| `aws_msk_username`, `aws_msk_password`                                            | `KAFKA_SASL_USERNAME` / `AWS_MSK_USERNAME`, `KAFKA_SASL_PASSWORD` / `AWS_MSK_PASSWORD` |
| `kafka_ssl_truststore_location`, `kafka_ssl_keystore_location`, … (`kafka_ssl_*`) | `KAFKA_SSL_*` (only when set)                                                          |

With a secret provider the same variables come from the secret (see
[environment.md](environment.md#secret-store-mode)). Referencing a variable that is not defined is
an EJS error; guard optional ones with `<%= typeof name !== 'undefined' ? name : '' %>`.

Use templates for credentials and endpoints only. Everything else is clearer as literal YAML.

## Base settings

```yaml
kafka_connect:
  kafka_connect_url: <%= kafka_connect_url %> # required in practice: where the REST API is
  # Fallback database connection for every service (see precedence below):
  db_host: <%= base_db_host %>
  db_port: <%= base_db_port %>
  db_user: <%= base_db_username %>
  db_password: <%= base_db_password %>

default_connector_settings: # shallow-merged under every service; the service wins
  topic_prefix: dbz.<%= project_name %>
  snapshot_mode: when_needed
```

## Services

The key of a service (`orders_service`) is its **service name**. It appears in connector, slot,
publication and signal-table names, so it must be a valid SQL identifier (`[A-Za-z_][A-Za-z0-9_]*`)
for any service that has a source connector.

| Key                                            | Type                 | Default                                        | Meaning                                                                                                                                                                                  |
| ---------------------------------------------- | -------------------- | ---------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `db_name`                                      | string, **required** |                                                | Logical database name. Credentials may map it to another physical database.                                                                                                              |
| `connector_name`                               | string               |                                                | Present → the service gets a Debezium source connector. Absent → the service is only a sink target. The value marks the service as a source; the connector's name is [derived](#naming). |
| `tables`                                       | string[]             |                                                | Tables to capture, without schema. Required and non-empty with `connector_name`.                                                                                                         |
| `schema`                                       | string               | see [Schemas](#schemas-and-physical-databases) | Schema of the tables, the heartbeat and the signal table.                                                                                                                                |
| `db_host`, `db_port`, `db_user`, `db_password` | string               |                                                | Connection as Kafka Connect sees it; see [precedence](#database-connection-precedence).                                                                                                  |
| `snapshot_mode`                                | string               | `when_needed`                                  | Debezium `snapshot.mode`.                                                                                                                                                                |
| `heartbeat_interval_ms`                        | number               | profile                                        | Debezium `heartbeat.interval.ms`.                                                                                                                                                        |
| `max_batch_size`                               | number               | profile                                        | Debezium `max.batch.size`.                                                                                                                                                               |
| `poll_interval_ms`                             | number               | `100`                                          | Debezium `poll.interval.ms`.                                                                                                                                                             |
| `topic_prefix`                                 | string               | `dbz.<project>`                                | Debezium `topic.prefix`.                                                                                                                                                                 |
| `slot_name`                                    | string               | `dbz_slot_<project>_<service>_all`             | Replication slot.                                                                                                                                                                        |
| `publication_name`                             | string               | `dbz_publication_<project>_<service>_all`      | Publication (auto-created in `filtered` mode).                                                                                                                                           |
| `database_server_name`                         | string               | `<project>_<service>_events`                   | Debezium `database.server.name`.                                                                                                                                                         |
| `enum_columns`                                 | `{table: [column]}`  |                                                | Columns whose PostgreSQL type is propagated (`column.propagate.source.type`), e.g. enums.                                                                                                |
| `column_exclude_list`                          | string               |                                                | Comma-separated `table.column` entries never captured. Each table must be in `tables`; the schema is prefixed for you.                                                                   |
| `table_primary_keys`                           | `{table: column}`    |                                                | Key column per source table, used by its sinks when `primary_key_field` is not set.                                                                                                      |
| `custom_connector_properties`                  | `{property: value}`  |                                                | Extra source properties, stringified. Applied last: they win over everything the toolkit sets.                                                                                           |
| `data_sharing`                                 | `{name: entry}`      |                                                | Sinks fed by this service's tables. See below.                                                                                                                                           |

The overrides `snapshot_mode`, `heartbeat_interval_ms`, `max_batch_size` and `poll_interval_ms`
apply only when truthy — `0` or an empty string keeps the profile value. Use
`custom_connector_properties` for anything else.

Example:

```yaml
orders_service:
  db_name: orders
  connector_name: orders-source
  tables: [customers, orders, order_lines]
  enum_columns:
    orders: [status]
  column_exclude_list: customers.email, customers.phone
  table_primary_keys:
    order_lines: line_id
  custom_connector_properties:
    snapshot.max.threads: 2
    tombstones.on.delete: false
```

## `data_sharing` (sinks)

Each entry replicates one table of the service into a table of another service.

| Key                 | Type                 | Default                                                                                                                                    | Meaning                                                                 |
| ------------------- | -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------- |
| `source_table`      | string, **required** |                                                                                                                                            | Captured table (must be in `tables`, or the topic never exists).        |
| `target_database`   | string, **required** |                                                                                                                                            | **Service key** of the target (`billing_service`), not a database name. |
| `target_table`      | string               | `source_table`                                                                                                                             | Table in the target database. Must exist.                               |
| `columns`           | string[]             | every column                                                                                                                               | Columns to replicate; others are dropped by a `ReplaceField` transform. |
| `primary_key_field` | string               | `table_primary_keys[source_table]`, else `id` / `uuid` / `primary_key` / `<table>_id` found in `columns`, else the first column, else `id` | Upsert key.                                                             |
| `target_dialect`    | string               | `postgresql`                                                                                                                               | JDBC dialect. Only `postgresql` is built in.                            |

```yaml
data_sharing:
  customers_to_billing:
    source_table: customers
    target_database: billing_service
    columns: [id, name, status]
  customers_to_analytics:
    source_table: customers
    target_database: analytics_service
    target_table: crm_customers
    columns: [id, name, status, created_at]
```

The entry's own key (`customers_to_billing`) is for readability only; it does not appear in any
name. An entry that cannot be built (missing `source_table`, unknown `target_database`, unsupported
dialect) is logged and skipped, and the rest of the configuration still applies.

Sinks:

- upsert (`insert.mode=upsert`) by the key column and apply deletes (`delete.enabled=true`);
- never create or alter tables (`auto.create=false`, `auto.evolve=false`, `schema.evolution=none`):
  create the replica table — with the replicated columns and a primary key on the upsert key —
  before the sink starts;
- unwrap the Debezium envelope (`ExtractField$Value` on `after`), so the replica receives the row
  state, not the change event;
- send records they cannot write to a dead-letter topic, `<sink connector name>-dlq`, with context
  headers.

All sinks into the same target service share one consumer group, `<project>.<target service>.sink`.
When the source service sets `topic_prefix`, the project part is the second dot-separated segment of
that prefix (`dbz.<project>` → `<project>`).

## Naming

`<project>` is `PROJECT_NAME` (default `app`, or the `projectName` default of a
[library wrapper](library.md)). `<service>` is the service key.

| Object                 | Name                                                                                               |
| ---------------------- | -------------------------------------------------------------------------------------------------- |
| Source connector       | `<project>-source-<service>-all-events`                                                            |
| Sink connector         | `<project>-sink-<target_table, non-alphanumerics → "-">-from-<source service>-to-<target service>` |
| Change topic           | `<topic_prefix>.<source schema>.<table>`                                                           |
| Heartbeat topic prefix | `<project>.heartbeat.<service>`                                                                    |
| Signal Kafka topic     | `<topic_prefix>.signal` (configured; signals are sent through the table)                           |
| Consumer group         | `<project>.<target service>.sink`                                                                  |
| Dead-letter topic      | `<sink connector name>-dlq`                                                                        |
| Replication slot       | `slot_name` or `dbz_slot_<project>_<service>_all`                                                  |
| Publication            | `publication_name` or `dbz_publication_<project>_<service>_all`                                    |
| Heartbeat table        | `<schema>.debezium_heartbeat`                                                                      |
| Signal table           | `<schema>.debezium_signal_<service>`                                                               |

`sync --prune project` (the default) deletes only connectors whose name starts with `<project>-`,
which is why two projects can share one Connect cluster.

Renaming a service, changing `PROJECT_NAME` or changing `target_table` renames connectors: `sync`
creates the new ones and prunes the old ones. A renamed source starts without offsets and with a new
slot, so it takes a fresh snapshot; drop the old slot (`SELECT pg_drop_replication_slot('…')`) so it
does not retain WAL forever.

## Schemas and physical databases

The schema of a service is resolved as:

1. `schema` of the service in the YAML;
2. `db_schema` of the service's database credentials (`DB_CONFIG_<NAME>` `schema`, or a secret's
   `SCHEMA`);
3. `DB_SCHEMA`;
4. `public`.

It qualifies the captured tables, the heartbeat and signal tables, and — for a sink target — the
replica table (written as `"schema"."table"` when it is not `public`). The topic name contains the
**source** schema, so changing a source schema changes its topics: pin `topic_prefix` and drain the
old topics before you move a schema.

Database credentials are looked up by the service's YAML `db_name`. They can map it to another
physical database (`DB_CONFIG_<NAME>` `db_name`, or a secret's `DB_NAME`). Together with the schema
this supports a **single database with one schema per service**:

```bash
DB_CONFIG_ORDERS='{"db_name":"platform","schema":"orders"}'
DB_CONFIG_BILLING='{"db_name":"platform","schema":"billing"}'
```

```yaml
orders_service: { db_name: orders_service, connector_name: orders-source, tables: [customers] }
billing_service: { db_name: billing_service }
```

In env mode, each `DB_CONFIG_<NAME>` entry is registered under two keys: its `db_name` (here
`platform`) and the logical key `<name>_service`, lower-cased (here `orders_service` and
`billing_service`); the logical key wins when both exist. With YAML `db_name`s equal to the logical
keys, both services land in database `platform`, each in its own schema. The suffix is `_service`
unless a library wrapper changes `serviceKeySuffix`.

In the usual one-database-per-service layout, `DB_CONFIG_ORDERS='{"db_name":"orders"}'` matches a
YAML `db_name: orders` through the first key.

## Database connection precedence

For each service, `db_host`, `db_port`, `db_user` and `db_password` are taken from, in order:

1. the service YAML;
2. the credentials of its database (`DB_CONFIG_<NAME>` in env mode, `<DB_CONFIG_SECRET_PREFIX>/<db_name>`
   with a secret provider);
3. the `kafka_connect` section.

These are the addresses **Kafka Connect** uses. When the CLI itself reaches the database under
another address (it runs on the host, Connect in a container), set `CLI_DB_HOST` / `CLI_DB_PORT`;
they are used for snapshot signals, `prepare` and the doctor, never written into connectors.

## Connector profiles

`CPU_OPTIMIZED=true` selects a low-CPU profile for laptops; anything else selects the production
profile.

| Property (source)                            | Production     | `CPU_OPTIMIZED=true` |
| -------------------------------------------- | -------------- | -------------------- |
| `snapshot.locking.mode`                      | `none`         | `shared`             |
| `snapshot.fetch.size`                        | `10000`        | `1024`               |
| `snapshot.max.threads`                       | `4`            | `1`                  |
| `max.queue.size`                             | `8192`         | `4096`               |
| `max.batch.size`                             | `2048`         | `512`                |
| `heartbeat.interval.ms`                      | `10000`        | `30000`              |
| `query.fetch.size`                           | `10000`        | `2048`               |
| `slot.retry.delay.ms`                        | `15000`        | `20000`              |
| `producer.override.linger.ms` / `batch.size` | `5` / `131072` | not set              |

| Property (sink)                       | Production | `CPU_OPTIMIZED=true` |
| ------------------------------------- | ---------- | -------------------- |
| `batch.size`                          | `50`       | `200`                |
| `consumer.override.max.poll.records`  | `50`       | `500`                |
| `consumer.override.fetch.max.wait.ms` | `50`       | `500`                |
| `connection.pool.max.size`            | `10`       | `5`                  |
| `connection.backoff.ms`               | `5000`     | `10000`              |

## What the toolkit sets on connectors

Run `render` to see the exact JSON. Highlights:

**Source** (`io.debezium.connector.postgresql.PostgresConnector`, one task):

- `plugin.name=pgoutput`, `publication.autocreate.mode=filtered` — the connector user must own the
  captured tables (or be allowed to create a publication for them);
- `replica.identity.autoset.values=<schema>.<table>:FULL` for every captured table, so updates and
  deletes carry the full old row;
- `table.include.list` = the tables plus the heartbeat and signal tables;
- heartbeats every `heartbeat.interval.ms`, running
  `UPDATE <schema>.debezium_heartbeat SET last_heartbeat = CURRENT_TIMESTAMP WHERE id = 1`;
- signals enabled on the `source` channel through `<schema>.debezium_signal_<service>`;
- compacted, auto-created topics (`topic.creation.default.cleanup.policy=compact`, one partition,
  broker-default replication);
- JSON converters with schemas, `decimal.handling.mode=double`, `time.precision.mode=connect`;
- self-healing: unlimited `slot.max.retries` and `errors.max.retries`,
  `retriable.restart.connector.wait.ms=60000`, `slot.drop.on.stop=false`.

**Sink** (`JDBC_SINK_CONNECTOR_CLASS`, default `io.confluent.connect.jdbc.JdbcSinkConnector`, two
tasks):

- `connection.url=jdbc:postgresql://<host>:<port>/<db>?stringtype=unspecified`;
- `insert.mode=upsert`, `delete.enabled=true`, key from the record key (`pk.mode=record_key` and the
  Debezium-sink spelling `primary.key.mode`);
- `fields.whitelist` (Confluent sink only) and the `filterColumns` transform restrict the columns;
- unlimited reconnection to the target database (`connection.attempts` = 2³¹−1 with
  `consumer.override.max.poll.interval.ms` raised to match), bounded statement retries
  (`max.retries=100`) so poison records reach the dead-letter topic;
- `consumer.override.isolation.level=read_committed`, `auto.offset.reset=earliest`.

**Kafka security** is applied to the source's producer (`producer.override.*`) and to the sink's
consumer, producer and `confluent.topic.*` clients — see [environment.md](environment.md#kafka).

## Validation

Before any command runs, the configuration is checked; the first problem stops the run:

- `services` (or `connectors`) must be present;
- every service with `connector_name` must have `db_name` and a non-empty `tables` list;
- `column_exclude_list` must be a string of `table.column` entries whose tables are in `tables` (a
  malformed entry would otherwise exclude nothing, silently).

`data_sharing` errors do not stop the run; the affected sink is skipped and logged.
