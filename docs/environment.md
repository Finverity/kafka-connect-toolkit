# Environment variables

Credentials and endpoints come from the environment — directly, or through a
[secret provider](secret-providers.md). Nothing secret belongs in the YAML.

- [Loading `.env` files](#loading-env-files)
- [Credential mode](#credential-mode)
- [Env mode](#env-mode)
- [Secret-store mode](#secret-store-mode)
- [Kafka](#kafka)
- [Database TLS](#database-tls)
- [CLI-side addresses](#cli-side-addresses)
- [Connectors and logging](#connectors-and-logging)
- [Doctor](#doctor)

## Loading `.env` files

`.env` of the working directory is loaded when present, then every `--env-file` in order. Loading
never overrides a variable that is already set: the real environment wins, then `.env`, then the
`--env-file`s. A `--env-file` that does not exist is ignored silently — check the path if a value
seems not to apply.

## Credential mode

| `NODE_ENV`           | `SECRET_PROVIDER`                                                        | Credentials come from                                   |
| -------------------- | ------------------------------------------------------------------------ | ------------------------------------------------------- |
| `local` or unset     | unset                                                                    | flat environment variables ([env mode](#env-mode))      |
| any                  | `env`                                                                    | flat environment variables                              |
| any                  | `aws`, `vault`, `kubernetes`, `conjur`, `cyberark`, or a registered name | that provider ([secret-store mode](#secret-store-mode)) |
| anything but `local` | unset                                                                    | AWS Secrets Manager                                     |

Credentials load in two steps: the application settings first (they are the
[template variables](configuration.md#templates) that render the configuration), then the database
credentials of every `db_name` the rendered configuration names.

## Env mode

| Variable                      | Default                        | Meaning                                                                                           |
| ----------------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------- |
| `PROJECT_NAME`                | `app`                          | Prefix of every connector, slot, publication and topic name.                                      |
| `KAFKA_CONNECT_URL`           | `http://localhost:8083`        | Kafka Connect REST API, as this process reaches it.                                               |
| `KAFKA_URL`                   | `localhost:9092`               | Bootstrap servers, as Kafka Connect reaches them (comma-separated).                               |
| `DB_HOST` (or `BASE_DB_HOST`) | `localhost`                    | PostgreSQL host, as Kafka Connect reaches it.                                                     |
| `DB_PORT` (or `BASE_DB_PORT`) | `5432`                         | PostgreSQL port.                                                                                  |
| `DEBEZIUM_DB_USERNAME`        | `DB_USERNAME`, else `postgres` | Database user of the connectors; needs `REPLICATION` for sources.                                 |
| `DEBEZIUM_DB_PASSWORD`        | `DB_PASSWORD`, else `postgres` | Its password.                                                                                     |
| `DB_SCHEMA`                   | `public`                       | Default schema of every service (see [schemas](configuration.md#schemas-and-physical-databases)). |
| `DB_CONFIG_<NAME>`            |                                | JSON describing one database: `{"db_name": "...", "schema": "..."}`.                              |

`DB_CONFIG_<NAME>` entries become database credentials with the host, port, user and password above
and the given `db_name` and `schema` (default `DB_SCHEMA`, else `public`). Each is registered under
its `db_name` and under `<name>_service` (see
[single-database deployments](configuration.md#schemas-and-physical-databases)). Variables whose name
contains `SECRET` or `ENV`, and values that are not JSON objects with `db_name`, are ignored. Without
any `DB_CONFIG_*`, every service uses the `kafka_connect` section of the configuration (each run
logs `No database credentials found for service …` — expected in that case).

Example (the quickstart):

```bash
PROJECT_NAME=quickstart
KAFKA_CONNECT_URL=http://localhost:28083
KAFKA_URL=kafka:29092
DB_HOST=postgres
DB_PORT=5432
DB_USERNAME=postgres
DB_PASSWORD=postgres
CPU_OPTIMIZED=true
CLI_DB_HOST=localhost
CLI_DB_PORT=25432
CLI_KAFKA_URL=localhost:29192
```

## Secret-store mode

| Variable                  | Meaning                                                                                                                                                                     |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `KAFKA_CONNECT_SECRET`    | Name of the secret holding the application settings (optional).                                                                                                             |
| `DB_CONFIG_SECRET_PREFIX` | Database credentials are read from `<prefix>/<db_name>` for every `db_name` in the configuration. Unset → no database secrets are read.                                     |
| `DB_CONFIG_DATABASES`     | Extra database names to read (comma-separated).                                                                                                                             |
| `DB_CONFIG_<NAME>`        | `{"db_name": "...", "master_path": "..."}`: `master_path` names a secret whose `username` / `password` replace the user of that database (for a separate replication user). |

The application secret (`KAFKA_CONNECT_SECRET`) is a JSON object; every key is optional:

```json
{
  "kafka_connect_url": "https://connect.internal:8083",
  "kafka_url": "b-1.kafka.internal:9096,b-2.kafka.internal:9096",
  "username": "kafka-user",
  "password": "kafka-password",
  "enable_kafka_sasl": "true",
  "kafka_sasl_mechanism": "SCRAM-SHA-512",
  "kafka_security_protocol": "SASL_SSL",
  "base_db_host": "db.internal",
  "base_db_port": "5432",
  "base_db_username": "debezium",
  "base_db_password": "…"
}
```

Each value falls back to the matching environment variable (`KAFKA_CONNECT_URL`, `KAFKA_URL`,
`KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `DB_HOST`, `DB_PORT`, `DB_USERNAME`, `DB_PASSWORD`).
For `ENABLE_KAFKA_SASL`, `KAFKA_SASL_MECHANISM` and `KAFKA_SECURITY_PROTOCOL` the environment
variable wins over the secret. Outside `NODE_ENV=local` the defaults are SASL **on**,
`SCRAM-SHA-512`, `SASL_SSL` and endpoint identification `https`, and there is no localhost
fallback for Connect, Kafka or the database — a missing value stays empty instead of silently
pointing at a local service.

A database secret (`<prefix>/<db_name>`) is a JSON object:

| Key                       | Meaning                                                 |
| ------------------------- | ------------------------------------------------------- |
| `HOST`, `PORT`            | Connection as Kafka Connect reaches it.                 |
| `USER_NAME` or `username` | User.                                                   |
| `PASSWORD` or `password`  | Password.                                               |
| `SCHEMA`                  | Schema (default `public`).                              |
| `DB_NAME`                 | Physical database name, when it differs from `db_name`. |

A database whose secret cannot be read is skipped with a warning; its services fall back to the
`kafka_connect` section.

## Kafka

| Variable                                                                               | Default (env mode)                     | Meaning                                                              |
| -------------------------------------------------------------------------------------- | -------------------------------------- | -------------------------------------------------------------------- |
| `ENABLE_KAFKA_SASL`                                                                    | `false`                                | `true` enables SASL.                                                 |
| `KAFKA_SASL_MECHANISM`                                                                 | `SCRAM-SHA-512` when SASL is on        | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`.                         |
| `KAFKA_SECURITY_PROTOCOL`                                                              | `SASL_SSL` when SASL is on             | e.g. `SASL_PLAINTEXT` for a broker without TLS.                      |
| `KAFKA_SASL_USERNAME` (or `AWS_MSK_USERNAME`)                                          |                                        | SASL user.                                                           |
| `KAFKA_SASL_PASSWORD` (or `AWS_MSK_PASSWORD`)                                          |                                        | SASL password.                                                       |
| `KAFKA_SSL_TRUSTSTORE_LOCATION`, `KAFKA_SSL_TRUSTSTORE_PASSWORD`                       |                                        | Trust store, as a path **inside the Connect worker**.                |
| `KAFKA_SSL_KEYSTORE_LOCATION`, `KAFKA_SSL_KEYSTORE_PASSWORD`, `KAFKA_SSL_KEY_PASSWORD` |                                        | Client certificate (mutual TLS).                                     |
| `KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM`                                          | not set (`https` in secret-store mode) | Host-name verification algorithm for `PLAIN`, written only when set. |

The settings are written into the connectors with the client prefixes Kafka Connect understands
(`producer.override.*`, `consumer.override.*`, `confluent.topic.*`), so the Connect worker must allow
client overrides (`connector.client.config.override.policy=All`, the default since Kafka 3.0). SCRAM
always verifies the broker host name (`https`). Without SASL the sinks use `PLAINTEXT`.

The doctor's Kafka admin client uses the same settings, with the brokers from `CLI_KAFKA_URL` when
set.

## Database TLS

| Variable                     | Used by                    | Meaning                                                                             |
| ---------------------------- | -------------------------- | ----------------------------------------------------------------------------------- |
| `DB_SSL`                     | signals, `prepare`, doctor | `true` connects over TLS; `false` (doctor) forces plain TCP.                        |
| `DB_CONNECTION_WITH_NO_SSL`  | signals, doctor            | `false` connects over TLS; `true` (doctor) forces plain TCP.                        |
| `DB_SSL_REJECT_UNAUTHORIZED` | `prepare`, doctor          | `true` verifies the server certificate (provide the CA with `NODE_EXTRA_CA_CERTS`). |

These apply to the CLI's own connections only. The doctor defaults to TLS outside `NODE_ENV=local`
and falls back to plain TCP when the server does not support TLS. Snapshot signals and `prepare`
use TLS only when asked to.

## CLI-side addresses

Kafka Connect and the CLI often see the database and the brokers under different addresses — Connect
inside a Docker network or a cluster, the CLI on a laptop or a CI runner. Connectors always get the
addresses Connect uses; these variables change only where **this process** connects:

| Variable        | Used for                                                  |
| --------------- | --------------------------------------------------------- |
| `CLI_DB_HOST`   | snapshot signals, `prepare`, the doctor's slot inspection |
| `CLI_DB_PORT`   | same                                                      |
| `CLI_KAFKA_URL` | the doctor's Kafka admin client (internal topic policies) |

## Connectors and logging

| Variable                    | Default                                       | Meaning                                                                        |
| --------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------ |
| `CPU_OPTIMIZED`             | `false`                                       | `true` selects the low-CPU [profile](configuration.md#connector-profiles).     |
| `JDBC_SINK_CONNECTOR_CLASS` | `io.confluent.connect.jdbc.JdbcSinkConnector` | Sink class; `io.debezium.connector.jdbc.JdbcSinkConnector` on Debezium images. |
| `KCT_LOG_FORMAT`            | pretty                                        | `json` prints one JSON object per line with ISO timestamps.                    |
| `KCT_LOG_LEVEL`             | `info`                                        | `debug`, `info`, `warn`, `error`, `silent`. `-d` sets `debug`.                 |

## Doctor

| Variable                                       | Default                                          | Meaning                                                                       |
| ---------------------------------------------- | ------------------------------------------------ | ----------------------------------------------------------------------------- |
| `DEBEZIUM_HEARTBEAT_THRESHOLD_MINUTES`         | `15`                                             | Heartbeat age that counts as stale.                                           |
| `DEBEZIUM_DOCTOR_STALE_ACTIVE_RESTART_MINUTES` | off                                              | Restart an active source whose heartbeat is older than this.                  |
| `DEBEZIUM_DOCTOR_VERIFY_TIMEOUT_MS`            | `240000`                                         | How long `--repair` waits for the recovery.                                   |
| `DEBEZIUM_DOCTOR_CONNECT_RECOVERY_TIMEOUT_MS`  | `900000`                                         | How long `--repair` waits for an unreachable Connect after fixing its topics. |
| `KAFKA_CONNECT_INTERNAL_TOPICS`                | `connect-configs,connect-offsets,connect-status` | Connect worker internal topics to check.                                      |
| `DEBEZIUM_DOCTOR_REPORT`                       |                                                  | Path of a JSON report to write.                                               |

See [doctor.md](doctor.md).
