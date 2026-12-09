/** Default PostgreSQL schema name used when no custom schema is configured. */
export const DEFAULT_DATABASE_SCHEMA = 'public';

/**
 * Max signed 32-bit integer, for connector properties with no documented
 * "unlimited" sentinel. Used by the Debezium source's `slot.max.retries`.
 *
 * DO NOT use this for the Confluent JDBC sink's `connection.attempts` budget as a way to
 * make it unbounded without the matching `consumer.override.max.poll.interval.ms`:
 * CachedConnectionProvider.newConnection() sleeps INSIDE the `synchronized
 * getConnection()` monitor, so a task blocked on a database outage can only be stopped
 * once the attempt budget expires.
 */
export const MAX_INT_32 = '2147483647';

/**
 * Kafka Connect / Debezium sentinel meaning "no retry limit" for properties
 * that support it natively (errors.max.retries, errors.retry.timeout).
 */
export const RETRY_NO_LIMIT = '-1';

/**
 * Connector / task states reported by `GET /connectors/{name}/status`.
 * PAUSED is the state stopAll leaves every connector in until resumeAll; FAILED is terminal —
 * Connect never leaves it on its own.
 */
export const CONNECTOR_STATE = Object.freeze({
  RUNNING: 'RUNNING',
  PAUSED: 'PAUSED',
  FAILED: 'FAILED',
} as const);

export type ConnectorState = (typeof CONNECTOR_STATE)[keyof typeof CONNECTOR_STATE];

/** Name of the heartbeat table every captured database must hold (see `prepare`). */
export const HEARTBEAT_TABLE = 'debezium_heartbeat';

/** Prefix of the per-service Debezium signal table: `debezium_signal_<service>`. */
export const SIGNAL_TABLE_PREFIX = 'debezium_signal_';

/** `true` selects the low-CPU profile (local development) instead of the production profile. */
export const isCpuOptimized = (): boolean => process.env.CPU_OPTIMIZED === 'true';

/**
 * Host and port THIS process uses for its own database connections (snapshot signals, `prepare`,
 * doctor slot checks), when they differ from what Kafka Connect uses — e.g. Connect reaches
 * `postgres:5432` inside a Docker network while the CLI runs on the host (`CLI_DB_HOST=localhost`).
 * Unset: the CLI connects where Connect does.
 */
export const resolveCliDatabaseEndpoint = (
  host: string | undefined,
  port: string | number | undefined,
): { host: string | undefined; port: string | number | undefined } => ({
  host: process.env.CLI_DB_HOST || host,
  port: process.env.CLI_DB_PORT || port,
});
