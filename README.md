# Kafka Connect Toolkit

[![CI](https://github.com/Finverity/kafka-connect-toolkit/actions/workflows/ci.yml/badge.svg)](https://github.com/Finverity/kafka-connect-toolkit/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/Finverity/kafka-connect-toolkit)](https://github.com/Finverity/kafka-connect-toolkit/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Node](https://img.shields.io/badge/node-%3E%3D20-brightgreen.svg)](https://nodejs.org/)

Declarative Kafka Connect manager for **Debezium PostgreSQL change data capture**. Describe your
databases, the tables to capture and the tables to replicate in YAML; the toolkit renders the
Debezium source and JDBC sink connectors, converges Kafka Connect on them, triggers incremental
snapshots when a replica needs backfilling, and audits (and repairs) CDC health.

```bash
npx kafka-connect-toolkit plan  -c config.yaml   # what would change (exit 1 on drift)
npx kafka-connect-toolkit sync  -c config.yaml   # create / update / prune connectors
npx kafka-connect-toolkit doctor --repair        # recover invalidated replication slots
```

## Table of contents

- [Overview](#overview)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [5-minute quickstart](#5-minute-quickstart)
- [Commands](#commands)
- [Configuration](#configuration)
- [Environment variables](#environment-variables)
- [Secret providers](#secret-providers)
- [Library API](#library-api)
- [CI/CD recipe](#cicd-recipe)
- [Troubleshooting](#troubleshooting)
- [Development](#development)
- [Release process](#release-process)
- [Contributing](#contributing)
- [License](#license)

## Overview

A typical setup has several services, each with its own PostgreSQL database (or its own schema in a
shared database). Some services **own** data that others need a read-only copy of:

```text
orders database ──(Debezium source)──► Kafka topics ──(JDBC sink)──► billing database
   customers, orders                  dbz.<project>.public.customers      customers (replica)
```

For each service you write one YAML file. A service with `connector_name` and `tables` gets a
Debezium source connector; each of its `data_sharing` entries becomes a JDBC sink connector that
upserts a chosen set of columns into a table of another service. The toolkit derives every
connector, slot, publication, topic, consumer group and dead-letter topic name, so a configuration
stays short and reviewable.

## Features

- **YAML configuration with includes and templates** — `!include`, `!include_dir` and EJS
  `<%= variables %>`; secrets come from the environment or a secret store, never from the YAML.
- **Idempotent sync** — creates missing connectors, updates changed ones, prunes the ones you
  removed (only those of your project by default), and leaves converged connectors untouched.
- **Drift detection** — `plan` (or `sync --dry-run`) prints the property-level diff with secrets
  masked and exits `1` when the cluster differs from the configuration.
- **Automatic backfills** — a new sink, or a sink that gains columns, gets a Debezium incremental
  snapshot of its source table through the source's signal table.
- **CDC doctor** — audits connectors, tasks, replication slots, heartbeats and the Connect internal
  topics; `--repair` drops invalidated slots, restarts failed connectors and re-compacts drifted
  internal topics, then verifies the recovery.
- **Database bootstrap** — `prepare` creates the heartbeat and signal tables Debezium needs and
  warns when `wal_level` is not `logical`.
- **Pluggable secrets** — flat environment variables, AWS Secrets Manager, HashiCorp Vault,
  Kubernetes mounted secrets, CyberArk Conjur, CyberArk CCP, or your own provider.
- **Kafka security** — PLAINTEXT, SASL/PLAIN, SASL/SCRAM-SHA-256/512, TLS trust and key stores.
- **Two connector profiles** — production throughput settings, or a low-CPU profile for laptops
  (`CPU_OPTIMIZED=true`).
- **Usable as a library** — wrap it in your own CLI with project defaults, or render connectors
  without touching a cluster.

## Prerequisites

| Component     | Requirement                                                                                                                                                                                |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Node.js       | 20 or later                                                                                                                                                                                |
| Kafka Connect | REST API reachable from where the CLI runs, with the [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) and a JDBC sink plugin |
| JDBC sink     | Confluent `io.confluent.connect.jdbc.JdbcSinkConnector` (default) or Debezium `io.debezium.connector.jdbc.JdbcSinkConnector` (`JDBC_SINK_CONNECTOR_CLASS`)                                 |
| PostgreSQL    | `wal_level=logical`; a user with `REPLICATION` that owns (or can alter) the captured tables; the heartbeat and signal tables ([`prepare`](docs/commands.md#prepare) creates them)          |
| Sink targets  | Replica tables must exist: sinks run with `auto.create=false` and `auto.evolve=false`                                                                                                      |

The bundled [`examples/docker-compose.yml`](examples/docker-compose.yml) runs PostgreSQL 15, Kafka
(KRaft) and Kafka Connect with Debezium 3.1 and the Confluent JDBC sink.

## Installation

The package is distributed as a tarball attached to each [GitHub Release](https://github.com/Finverity/kafka-connect-toolkit/releases)
(it is not published to the npm registry). Pin the version you want:

```bash
# as a dev dependency of the project that owns the configuration (recommended)
npm i -D https://github.com/Finverity/kafka-connect-toolkit/releases/download/v1.0.0/finverity-kafka-connect-toolkit-1.0.0.tgz
npx kafka-connect-toolkit --help

# yarn v1
yarn add -D https://github.com/Finverity/kafka-connect-toolkit/releases/download/v1.0.0/finverity-kafka-connect-toolkit-1.0.0.tgz

# globally
npm i -g https://github.com/Finverity/kafka-connect-toolkit/releases/download/v1.0.0/finverity-kafka-connect-toolkit-1.0.0.tgz
kafka-connect-toolkit --help
```

The package installs two equivalent binaries: `kafka-connect-toolkit` and the short `kct`.

To read secrets from AWS Secrets Manager, also install the optional peer dependency:

```bash
npm i @aws-sdk/client-secrets-manager
```

## 5-minute quickstart

The quickstart captures `orders.customers` and `orders.orders` and replicates three columns of
`customers` into the `billing` database. It needs Docker and Node.js 20+.

```bash
git clone https://github.com/Finverity/kafka-connect-toolkit.git
cd kafka-connect-toolkit
npm ci && npm run build

# 1. PostgreSQL (localhost:25432), Kafka (localhost:29192), Kafka Connect (localhost:28083)
npm run e2e:up

# 2. heartbeat + signal tables in the captured database
npx kafka-connect-toolkit prepare --env-file examples/quickstart/.env.example -c examples/quickstart/config.yaml

# 3. what would be created — exits 1 because the cluster is empty
npx kafka-connect-toolkit plan --env-file examples/quickstart/.env.example -c examples/quickstart/config.yaml

# 4. create the source and the sink
npx kafka-connect-toolkit sync --env-file examples/quickstart/.env.example -c examples/quickstart/config.yaml
npx kafka-connect-toolkit status --env-file examples/quickstart/.env.example -c examples/quickstart/config.yaml
```

Check the replica (the source's initial snapshot fills it within seconds):

```bash
psql postgresql://postgres:postgres@localhost:25432/billing -c 'SELECT * FROM customers ORDER BY id'
# or, without a local psql:
docker compose -f examples/docker-compose.yml exec postgres psql -U postgres -d billing -c 'SELECT * FROM customers ORDER BY id'
```

Insert or update a row in `orders.customers` and run the query again: the change arrives through
Kafka. Run `plan` once more — it now exits `0` (converged). `npm run e2e:down` removes the stack and
its volumes. [`examples/README.md`](examples/README.md) walks through the files.

## Commands

Every command accepts `-c/--configFile <file>` (default `config.yaml`, relative to the working
directory), `--env-file <file>` (repeatable) and `-d/--debug`.

| Command   | Legacy flag               | What it does                                                                                                                       |
| --------- | ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `init`    | _(none — the default)_    | Creates configured connectors that do not exist yet; never updates or deletes.                                                     |
| `sync`    | `-s`, `--sync`            | Converges the cluster: create, update, prune; triggers snapshots for new or widened sinks. `--prune`, `--dry-run`.                 |
| `plan`    | `--sync --dry-run`        | Same comparison as `sync`, writes nothing, prints the diff; exit `1` when anything would change.                                   |
| `render`  |                           | Prints the connector JSON without contacting Kafka Connect. Secrets masked unless `--show-secrets`; `-o <file>` writes it.         |
| `status`  | `--status`                | State of every connector and task on the cluster.                                                                                  |
| `stop`    | `--stop`, `--stopAll`     | Pauses **every** connector on the cluster (aliases `stopAll`, `stop-all`).                                                         |
| `resume`  | `--resume`, `--resumeAll` | Resumes every connector, then waits up to 30 s for RUNNING and reports stragglers (aliases `resumeAll`, `resume-all`).             |
| `remove`  | `-r`, `--removeAll`       | **Deletes every connector on the cluster**, including ones this configuration does not manage (aliases `removeAll`, `remove-all`). |
| `doctor`  | `--doctor`, `--dr`        | Audits CDC health; `--repair`, `--strict`, `--resume-paused`. Exit `0` healthy, `2` unhealthy.                                     |
| `prepare` |                           | Creates the heartbeat and signal tables in each captured database; warns when `wal_level` is not `logical`.                        |

`--prune project|all|none` (with `sync` and `plan`, default `project`) decides which registered
connectors absent from the configuration are deleted: `project` deletes only those named
`<project_name>-…`, `all` deletes any, `none` deletes nothing.

Exit codes: `0` success, `1` error (or `plan` with pending changes, or a failed `prepare`), `2`
unhealthy `doctor` verdict. Full reference: [docs/commands.md](docs/commands.md).

## Configuration

A root file names the base settings and the services, usually one file per service:

```yaml
# config.yaml
base: !include base.yaml
services: !include_dir services # every *.yaml / *.yml, merged in file-name order
```

```yaml
# base.yaml — <%= %> values come from the credentials (environment or secret store)
kafka_connect:
  kafka_connect_url: <%= kafka_connect_url %>
  db_host: <%= base_db_host %>
  db_port: <%= base_db_port %>
  db_user: <%= base_db_username %>
  db_password: <%= base_db_password %>

default_connector_settings: # merged under every service; the service wins
  topic_prefix: dbz.<%= project_name %>
  snapshot_mode: when_needed
```

```yaml
# services/orders.yaml
orders_service:
  db_name: orders
  connector_name: orders-source # present → a Debezium source connector
  tables: [customers, orders]
  column_exclude_list: customers.email
  data_sharing:
    customers_to_billing:
      source_table: customers
      target_database: billing_service # another service key
      columns: [id, name, status]
```

```yaml
# services/billing.yaml — no connector_name: a sink target only
billing_service:
  db_name: billing
```

With `PROJECT_NAME=quickstart` this yields:

| Object            | Name                                                                   |
| ----------------- | ---------------------------------------------------------------------- |
| Source connector  | `quickstart-source-orders_service-all-events`                          |
| Sink connector    | `quickstart-sink-customers-from-orders_service-to-billing_service`     |
| Topic             | `dbz.quickstart.public.customers`                                      |
| Replication slot  | `dbz_slot_quickstart_orders_service_all`                               |
| Publication       | `dbz_publication_quickstart_orders_service_all`                        |
| Consumer group    | `quickstart.billing_service.sink`                                      |
| Dead-letter topic | `quickstart-sink-customers-from-orders_service-to-billing_service-dlq` |
| Signal table      | `public.debezium_signal_orders_service`                                |

Every key, the naming rules, schemas, the connector profiles and the properties the toolkit sets:
[docs/configuration.md](docs/configuration.md).

## Environment variables

The most used ones; the full list is in [docs/environment.md](docs/environment.md).

| Variable                                        | Default                                        | Purpose                                                                                    |
| ----------------------------------------------- | ---------------------------------------------- | ------------------------------------------------------------------------------------------ |
| `PROJECT_NAME`                                  | `app`                                          | Prefix of every connector, slot, publication and topic name.                               |
| `KAFKA_CONNECT_URL`                             | `http://localhost:8083`                        | Kafka Connect REST API.                                                                    |
| `KAFKA_URL`                                     | `localhost:9092`                               | Brokers, **as Kafka Connect reaches them**.                                                |
| `DB_HOST` / `DB_PORT`                           | `localhost` / `5432`                           | PostgreSQL, as Kafka Connect reaches it.                                                   |
| `DEBEZIUM_DB_USERNAME` / `DEBEZIUM_DB_PASSWORD` | `DB_USERNAME` / `DB_PASSWORD`, else `postgres` | Replication user of the source connectors.                                                 |
| `DB_CONFIG_<NAME>`                              |                                                | Per-database JSON `{"db_name", "schema", "master_path"}`.                                  |
| `DB_SCHEMA`                                     | `public`                                       | Default schema of every service.                                                           |
| `NODE_ENV`                                      | `local`                                        | `local` reads flat variables; anything else defaults to AWS Secrets Manager.               |
| `SECRET_PROVIDER`                               |                                                | `env`, `aws`, `vault`, `kubernetes`, `conjur`, `cyberark`.                                 |
| `ENABLE_KAFKA_SASL`, `KAFKA_SASL_MECHANISM`     | `false`, `SCRAM-SHA-512`                       | Broker authentication.                                                                     |
| `CPU_OPTIMIZED`                                 | `false`                                        | `true` selects the low-CPU connector profile.                                              |
| `CLI_DB_HOST`, `CLI_DB_PORT`, `CLI_KAFKA_URL`   |                                                | Addresses **this process** uses when they differ from what Connect uses (Docker networks). |
| `JDBC_SINK_CONNECTOR_CLASS`                     | Confluent JDBC sink                            | Sink connector class.                                                                      |
| `KCT_LOG_FORMAT`, `KCT_LOG_LEVEL`               | pretty, `info`                                 | `json` for one JSON object per line.                                                       |

`.env` in the working directory is loaded automatically, then every `--env-file`. A file never
overrides a variable that is already set — neither one from the real environment nor one from an
earlier file.

## Secret providers

Outside `NODE_ENV=local`, application settings come from the secret named by
`KAFKA_CONNECT_SECRET` and database credentials from `<DB_CONFIG_SECRET_PREFIX>/<db_name>`, read
through the provider `SECRET_PROVIDER` selects:

| Provider     | Configuration                                                                                             |
| ------------ | --------------------------------------------------------------------------------------------------------- |
| `aws`        | `AWS_REGION` (optional); needs `@aws-sdk/client-secrets-manager`                                          |
| `vault`      | `VAULT_ADDR`, `VAULT_TOKEN` or `VAULT_ROLE_ID` + `VAULT_SECRET_ID`, `VAULT_KV_VERSION`, `VAULT_NAMESPACE` |
| `kubernetes` | `K8S_SECRETS_PATH` (default `/etc/secrets`), `K8S_SECRET_ALIASES`                                         |
| `conjur`     | `CONJUR_URL`, `CONJUR_ACCOUNT`, `CONJUR_LOGIN`, `CONJUR_API_KEY`, `CONJUR_SSL_VERIFY`                     |
| `cyberark`   | `CYBERARK_BASE_URL`, `CYBERARK_APP_ID`, `CYBERARK_SAFE`, `CYBERARK_CERT_PATH`, `CYBERARK_KEY_PATH`        |

Secret layouts, examples and custom providers: [docs/secret-providers.md](docs/secret-providers.md).

## Library API

The package is ESM and ships its TypeScript types.

```ts
import { runCli } from '@finverity/kafka-connect-toolkit';

// Your platform's own CLI: project defaults, same commands.
process.exitCode = await runCli(process.argv.slice(2), {
  defaults: { projectName: 'myplatform' },
  defaultArgs: { prune: 'all' },
});
```

```ts
import { Application, buildExpectedConnectors } from '@finverity/kafka-connect-toolkit';

// Render connectors in a test, without a cluster.
const app = new Application();
const { config, credentials } = await app.loadConfigurationAndCredentials({
  operation: 'render',
  configFile: 'config.yaml',
  debug: false,
});
const connectors = buildExpectedConnectors(config, credentials.application.project_name ?? 'app', credentials);
```

More: [docs/library.md](docs/library.md).

## CI/CD recipe

Schema migrations on captured tables should not race the connectors. Wrap them:

```bash
npx kafka-connect-toolkit stop   -c config.yaml   # pause every connector (slots are kept)
npm run migrate                                     # your migrations
npx kafka-connect-toolkit sync   -c config.yaml   # apply configuration changes shipped with them
npx kafka-connect-toolkit resume -c config.yaml   # resume and wait for RUNNING
```

In pull-request CI, run `plan` against the target environment to see what a merge would change;
its exit code is `1` when the cluster differs from the configuration. Scheduled `doctor` runs catch
invalidated slots before data goes missing. Full pipeline examples (GitHub Actions):
[docs/ci-cd.md](docs/ci-cd.md).

## Troubleshooting

| Symptom                                                     | Usual cause                                                                           |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| Snapshot signal skipped: `getaddrinfo ENOTFOUND postgres`   | Connect reaches the database under a Docker name; set `CLI_DB_HOST` / `CLI_DB_PORT`.  |
| Sink task fails with `relation "…" does not exist`          | Replica tables are never created by the sink; create them first (a migration).        |
| Source fails with `Unable to obtain valid replication slot` | The slot was invalidated (`max_slot_wal_keep_size`); run `doctor --repair`.           |
| `relation "public.debezium_heartbeat" does not exist`       | Run `prepare`.                                                                        |
| `No database credentials found for service …`               | Informational in env mode without `DB_CONFIG_*`: the `kafka_connect` section is used. |

More: [docs/troubleshooting.md](docs/troubleshooting.md), [docs/doctor.md](docs/doctor.md),
[docs/snapshots.md](docs/snapshots.md).

## Development

```bash
npm ci
npm run lint && npm run format:check && npm run typecheck
npm test                 # unit tests (Vitest)
npm run test:cov         # with coverage

npm run build            # dist/, needed by the end-to-end suite
npm run e2e:up           # PostgreSQL + Kafka + Kafka Connect in Docker
npm run test:e2e         # drives the real CLI against the stack
npm run e2e:down
```

## Release process

1. Bump `version` in `package.json` and add a [`CHANGELOG.md`](CHANGELOG.md) entry; merge to `main`.
2. Tag the merge commit `vX.Y.Z` (matching `package.json`) and push the tag.
3. The [release workflow](.github/workflows/release.yml) lints, type-checks, tests, builds and
   packs, then attaches the tarball to the GitHub Release. Nothing is published to the npm
   registry.

## Contributing

Issues and pull requests are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) and the
[Code of Conduct](CODE_OF_CONDUCT.md). Report vulnerabilities privately as described in
[SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE) © 2026 Finverity
