# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.0.0] - 2026-12-09

First public release: a TypeScript rewrite of an in-house Kafka Connect manager, published as a
standalone package.

### Added

- CLI `kafka-connect-toolkit` (alias `kct`) with subcommands `init`, `sync`, `plan`, `render`,
  `status`, `stop`, `resume`, `remove`, `doctor` and `prepare`; the legacy flags (`--sync`,
  `--status`, `--stop`, `--resume`, `-r`, `--doctor`) keep working.
- `plan` and `sync --dry-run`: property-level diff with secrets masked; exit code `1` on drift.
- `render`: the connector JSON without contacting Kafka Connect; secrets masked unless
  `--show-secrets`; `-o` writes a file.
- `prepare`: creates the heartbeat and signal tables and warns when `wal_level` is not `logical`.
- `sync --prune project|all|none`; the default `project` deletes only connectors named
  `<project_name>-…`, so several projects can share one Connect cluster.
- Configuration composed with `!include` and `!include_dir`, rendered with EJS, under `base:` and
  `services:` (or `connectors:`).
- `--env-file` (repeatable) and automatic `.env` loading.
- Secret providers: AWS Secrets Manager (optional peer dependency), HashiCorp Vault, Kubernetes
  mounted files, CyberArk Conjur, CyberArk CCP, plus `SecretProviderFactory.register` for custom
  ones.
- `CLI_DB_HOST`, `CLI_DB_PORT` and `CLI_KAFKA_URL` for when the CLI reaches the database and brokers
  under other addresses than Kafka Connect.
- `KCT_LOG_FORMAT=json` and `KCT_LOG_LEVEL`.
- Library API: `runCli`, `Application` (with `defaults`, `baseDir`, `defaultArgs`), the pure
  `buildExpectedConnectors`, builders, operations and types.
- Doctor: replication slot, heartbeat, connector, task and Connect internal-topic audit; `--repair`
  with verification; JSON report (`DEBEZIUM_DOCTOR_REPORT`).
- Automatic incremental snapshot signals for new sinks and sinks that gain columns, on both the
  Confluent and the Debezium JDBC sink.
- Docker Compose example stack, quickstart configuration and an end-to-end test suite.

### Changed (compared with the in-house tool)

- The doctor's default Connect internal topics are Kafka's stock `connect-configs`,
  `connect-offsets` and `connect-status`; set `KAFKA_CONNECT_INTERNAL_TOPICS` for others.
- The AWS region comes from `AWS_REGION` or the SDK's own resolution; there is no built-in default
  region.
- The default project name is `app` (`PROJECT_NAME`).

[Unreleased]: https://github.com/Finverity/kafka-connect-toolkit/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/Finverity/kafka-connect-toolkit/releases/tag/v1.0.0
