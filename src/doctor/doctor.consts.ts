/**
 * Constants of the Debezium doctor (`kafka-connect-toolkit doctor [--repair] [--strict]`).
 *
 * The doctor exists because a Debezium source connector cannot recover on its own
 * from a replication slot that PostgreSQL has invalidated (`wal_status = 'lost'`,
 * `restart_lsn IS NULL`): it neither drops nor recreates the slot, every task
 * restart fails with "Unable to obtain valid replication slot", and CDC stays dead
 * until an operator drops the slot by hand.
 */

/** Replication slot state as seen in pg_replication_slots. */
export const SLOT_STATE = Object.freeze({
  ACTIVE: 'active',
  INACTIVE: 'inactive',
  LOST: 'lost',
  MISSING: 'missing',
} as const);

export type SlotState = (typeof SLOT_STATE)[keyof typeof SLOT_STATE];

/** Kafka Connect connector/task states (REST API `state` values). */
export const CONNECTOR_STATE = Object.freeze({
  RUNNING: 'RUNNING',
  PAUSED: 'PAUSED',
  FAILED: 'FAILED',
  UNASSIGNED: 'UNASSIGNED',
  STOPPED: 'STOPPED',
} as const);

/** Issue codes reported by the doctor. Stable strings — they end up in reports and alerts. */
export const DOCTOR_ISSUE = Object.freeze({
  CONNECTOR_MISSING: 'connector_missing',
  CONNECTOR_UNREADABLE: 'connector_unreadable',
  CONNECTOR_PAUSED: 'connector_paused',
  CONNECTOR_FAILED: 'connector_failed',
  TASK_FAILED: 'task_failed',
  SLOT_LOST: 'slot_lost',
  SLOT_LOST_BUT_ACTIVE: 'slot_lost_but_active',
  SLOT_MISSING: 'slot_missing',
  SLOT_INACTIVE: 'slot_inactive',
  HEARTBEAT_STALE: 'heartbeat_stale',
  HEARTBEAT_TABLE_MISSING: 'heartbeat_table_missing',
  DB_UNREACHABLE: 'db_unreachable',
  TOPIC_MISSING: 'topic_missing',
  TOPIC_POLICY_DRIFT: 'topic_policy_drift',
} as const);

export type DoctorIssue = (typeof DOCTOR_ISSUE)[keyof typeof DOCTOR_ISSUE];

/**
 * Issues that clear on their own within minutes (a deploy tearing connectors down and
 * re-registering them, a task that is still creating its slot). A verdict made only
 * of these does not fail the doctor unless `--strict` is given.
 */
export const TRANSIENT_ISSUES: readonly DoctorIssue[] = Object.freeze([
  DOCTOR_ISSUE.SLOT_INACTIVE,
  DOCTOR_ISSUE.SLOT_MISSING,
]);

/** Repair actions the doctor can plan. Executed only with `--repair`. */
export const DOCTOR_ACTION = Object.freeze({
  DROP_SLOT: 'drop_slot',
  RESTART_CONNECTOR: 'restart_connector',
  RESUME_CONNECTOR: 'resume_connector',
  SYNC_CONNECTOR: 'sync_connector',
  COMPACT_TOPIC: 'compact_topic',
} as const);

export type DoctorAction = (typeof DOCTOR_ACTION)[keyof typeof DOCTOR_ACTION];

/** Why a planned connector action was not executed in --repair. */
export const DOCTOR_SKIP_REASON = Object.freeze({
  NEEDS_SYNC: 'connector is not registered - run --sync to (re)create it',
  NEEDS_RESUME_FLAG:
    'resuming a paused connector requires --resume-paused (a pause may be a deliberate migration window)',
} as const);

export const DOCTOR_MODE = Object.freeze({
  CHECK: 'check',
  REPAIR: 'repair',
} as const);

export type DoctorMode = (typeof DOCTOR_MODE)[keyof typeof DOCTOR_MODE];

/** Environment variables read by the doctor. */
export const DOCTOR_ENV = Object.freeze({
  REPORT_PATH: 'DEBEZIUM_DOCTOR_REPORT',
  HEARTBEAT_THRESHOLD_MINUTES: 'DEBEZIUM_HEARTBEAT_THRESHOLD_MINUTES',
  VERIFY_TIMEOUT_MS: 'DEBEZIUM_DOCTOR_VERIFY_TIMEOUT_MS',
  STALE_ACTIVE_RESTART_MINUTES: 'DEBEZIUM_DOCTOR_STALE_ACTIVE_RESTART_MINUTES',
  CONNECT_RECOVERY_TIMEOUT_MS: 'DEBEZIUM_DOCTOR_CONNECT_RECOVERY_TIMEOUT_MS',
  INTERNAL_TOPICS: 'KAFKA_CONNECT_INTERNAL_TOPICS',
} as const);

/** Kafka Connect refuses to boot unless its internal topics are exactly `compact`. */
export const REQUIRED_CLEANUP_POLICY = 'compact';
export const CLEANUP_POLICY_CONFIG_NAME = 'cleanup.policy';

/**
 * Default Connect worker internal topics (CONNECT_{CONFIG,OFFSET,STATUS}_STORAGE_TOPIC).
 * Override with KAFKA_CONNECT_INTERNAL_TOPICS (comma-separated) when a worker uses others.
 */
export const DEFAULT_CONNECT_INTERNAL_TOPICS: readonly string[] = Object.freeze([
  // Kafka's stock connect-distributed.properties names.
  'connect-configs',
  'connect-offsets',
  'connect-status',
]);

/** kafkajs ConfigSource.DYNAMIC_TOPIC_CONFIG — topic-level overrides that an AlterConfigs must preserve. */
export const KAFKA_CONFIG_SOURCE_DYNAMIC_TOPIC = 1;

/** Minutes without a heartbeat after which a streaming source is considered stale. */
export const DEFAULT_HEARTBEAT_THRESHOLD_MINUTES = 15;

/** How long `--repair` waits for restarted connectors to re-attach their slots. */
export const DEFAULT_VERIFY_TIMEOUT_MS = 240_000;
export const VERIFY_POLL_INTERVAL_MS = 5_000;

/**
 * How long `--repair` waits for a crash-looping Connect worker to come back after the
 * topic pre-flight fixed its internal topics. Covers one orchestrator restart cycle plus boot.
 */
export const DEFAULT_CONNECT_RECOVERY_TIMEOUT_MS = 900_000;
export const CONNECT_RECOVERY_POLL_INTERVAL_MS = 15_000;

/** Throttle between Connect REST writes (matches the sync operation's write throttle). */
export const DOCTOR_WRITE_THROTTLE_MS = 300;

export const DOCTOR_EXIT_CODE = Object.freeze({
  HEALTHY: 0,
  UNHEALTHY: 2,
} as const);

export const KAFKA_DOCTOR_CLIENT_ID = 'kafka-connect-doctor';

/** Kafka Connect < 3.0 answers a connector restart with 204 and ignores includeTasks. */
export const HTTP_STATUS_NO_CONTENT = 204;

/** PostgreSQL SQLSTATE codes the inspector distinguishes. */
export const PG_ERROR_CODE = Object.freeze({
  UNDEFINED_TABLE: '42P01',
  UNDEFINED_COLUMN: '42703',
} as const);
