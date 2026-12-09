import type { ConnectorStatus } from '../types.js';
import {
  CONNECTOR_STATE,
  DEFAULT_HEARTBEAT_THRESHOLD_MINUTES,
  DOCTOR_ACTION,
  DOCTOR_EXIT_CODE,
  DOCTOR_ISSUE,
  REQUIRED_CLEANUP_POLICY,
  SLOT_STATE,
  TRANSIENT_ISSUES,
  type DoctorAction,
  type DoctorIssue,
  type SlotState,
} from './doctor.consts.js';
import type {
  DiagnosedItem,
  DiagnosisSummary,
  Heartbeat,
  SinkDiagnosis,
  SlotRow,
  SourceDiagnosis,
  TopicAction,
  TopicPolicy,
  TopicsDiagnosis,
} from './doctor.types.js';

/**
 * Pure diagnosis rules of the Debezium doctor. No I/O here — everything is
 * unit-testable from the observed facts (slot row, heartbeat, connector status).
 */

/** Classifies a pg_replication_slots row (null when the slot does not exist). */
export const classifySlot = (row: SlotRow | null | undefined): SlotState => {
  if (!row) {
    return SLOT_STATE.MISSING;
  }
  // PostgreSQL >= 13 reports `lost` once max_slot_wal_keep_size was exceeded; older
  // versions only null out restart_lsn. Either is an invalidated, unusable slot.
  if (row.wal_status === 'lost' || row.restart_lsn === null || row.restart_lsn === undefined) {
    return SLOT_STATE.LOST;
  }
  return row.active ? SLOT_STATE.ACTIVE : SLOT_STATE.INACTIVE;
};

const minutesSinceHeartbeat = (heartbeat: Heartbeat | null | undefined): number | null => {
  const minutes = heartbeat?.minutesSinceHeartbeat;
  return typeof minutes === 'number' && Number.isFinite(minutes) ? minutes : null;
};

const isHeartbeatStale = (heartbeat: Heartbeat | null | undefined, thresholdMinutes: number): boolean => {
  const minutes = minutesSinceHeartbeat(heartbeat);
  return Boolean(heartbeat?.exists) && minutes !== null && minutes > thresholdMinutes;
};

/**
 * An ACTIVE slot with RUNNING tasks and a stale heartbeat is ambiguous: the
 * heartbeat query only runs while streaming, so a long initial snapshot looks the
 * same as a wedged connector. Restarting would abort the snapshot, so the restart is
 * opt-in behind a much larger threshold.
 */
const exceedsStaleActiveThreshold = (
  heartbeat: Heartbeat | null | undefined,
  staleActiveRestartMinutes: number | null,
): boolean => {
  const minutes = minutesSinceHeartbeat(heartbeat);
  return (
    typeof staleActiveRestartMinutes === 'number' &&
    Number.isFinite(staleActiveRestartMinutes) &&
    staleActiveRestartMinutes > 0 &&
    minutes !== null &&
    minutes > staleActiveRestartMinutes
  );
};

const hasFailedTask = (connectorStatus: ConnectorStatus | null | undefined): boolean =>
  (connectorStatus?.tasks || []).some((task) => task.state === CONNECTOR_STATE.FAILED);

const buildResult = <TIdentity extends object>(
  identity: TIdentity,
  issues: DoctorIssue[],
  actions: DoctorAction[],
): TIdentity & DiagnosedItem => ({
  ...identity,
  healthy: issues.length === 0,
  issues,
  actions,
});

interface SlotFacts {
  slotState: SlotState;
  slotActive: boolean;
  isPaused: boolean;
  stale: boolean;
  heartbeat: Heartbeat | null | undefined;
  staleActiveRestartMinutes: number | null;
}

/** Records the slot issues and actions; returns whether the slot calls for a connector restart. */
const diagnoseSlot = (
  { slotState, slotActive, isPaused, stale, heartbeat, staleActiveRestartMinutes }: SlotFacts,
  issues: DoctorIssue[],
  actions: DoctorAction[],
): boolean => {
  switch (slotState) {
    case SLOT_STATE.LOST:
      if (slotActive) {
        // Should not happen (PostgreSQL only invalidates detached slots) — never drop a slot in use.
        issues.push(DOCTOR_ISSUE.SLOT_LOST_BUT_ACTIVE);
        return false;
      }
      issues.push(DOCTOR_ISSUE.SLOT_LOST);
      actions.push(DOCTOR_ACTION.DROP_SLOT);
      // Resume (already planned) recreates the slot for a paused connector; no restart needed.
      return !isPaused;
    case SLOT_STATE.MISSING:
      // A running task with a fresh heartbeat and no slot is still creating it — leave it alone.
      issues.push(DOCTOR_ISSUE.SLOT_MISSING);
      return stale && !isPaused;
    case SLOT_STATE.INACTIVE:
      // Fresh heartbeat + inactive slot is the deploy-teardown transient; only a stale one is stuck.
      issues.push(DOCTOR_ISSUE.SLOT_INACTIVE);
      return stale && !isPaused;
    case SLOT_STATE.ACTIVE:
      return stale && exceedsStaleActiveThreshold(heartbeat, staleActiveRestartMinutes);
    default:
      return false;
  }
};

export interface SourceServiceFacts {
  serviceName: string;
  connectorName: string;
  slotName: string;
  /** One of SLOT_STATE (from classifySlot). */
  slotState: SlotState;
  /** Raw `active` flag; guards against dropping a slot in use. */
  slotActive?: boolean;
  heartbeat: Heartbeat | null | undefined;
  /** Kafka Connect status payload, null when the connector is not registered. */
  connectorStatus: ConnectorStatus | null | undefined;
  heartbeatThresholdMinutes?: number;
  /** Opt-in restart of an ACTIVE slot whose heartbeat is older than this. */
  staleActiveRestartMinutes?: number | null;
}

/** Diagnoses one Debezium source service (connector + replication slot + heartbeat). */
export const diagnoseSourceService = ({
  serviceName,
  connectorName,
  slotName,
  slotState,
  slotActive = false,
  heartbeat,
  connectorStatus,
  heartbeatThresholdMinutes = DEFAULT_HEARTBEAT_THRESHOLD_MINUTES,
  staleActiveRestartMinutes = null,
}: SourceServiceFacts): SourceDiagnosis => {
  const identity = { serviceName, connectorName, slotName };

  if (!connectorStatus) {
    return buildResult(identity, [DOCTOR_ISSUE.CONNECTOR_MISSING], [DOCTOR_ACTION.SYNC_CONNECTOR]);
  }

  const issues: DoctorIssue[] = [];
  const actions: DoctorAction[] = [];
  const connectorState = connectorStatus.connector?.state;
  const isPaused = connectorState === CONNECTOR_STATE.PAUSED;
  // A paused connector has no running task and no heartbeat by definition: resuming is
  // the recovery, and its slot is still judged below (it may be sitting on a lost one).
  const taskFailed = !isPaused && hasFailedTask(connectorStatus);
  const stale = !isPaused && isHeartbeatStale(heartbeat, heartbeatThresholdMinutes);

  if (isPaused) {
    issues.push(DOCTOR_ISSUE.CONNECTOR_PAUSED);
    actions.push(DOCTOR_ACTION.RESUME_CONNECTOR);
  }
  if (connectorState === CONNECTOR_STATE.FAILED) issues.push(DOCTOR_ISSUE.CONNECTOR_FAILED);
  if (taskFailed) issues.push(DOCTOR_ISSUE.TASK_FAILED);
  if (stale) issues.push(DOCTOR_ISSUE.HEARTBEAT_STALE);
  if (!isPaused && heartbeat && heartbeat.exists === false) issues.push(DOCTOR_ISSUE.HEARTBEAT_TABLE_MISSING);

  const slotNeedsRestart = diagnoseSlot(
    { slotState, slotActive, isPaused, stale, heartbeat, staleActiveRestartMinutes },
    issues,
    actions,
  );
  if (taskFailed || connectorState === CONNECTOR_STATE.FAILED || slotNeedsRestart) {
    actions.push(DOCTOR_ACTION.RESTART_CONNECTOR);
  }

  return buildResult(identity, issues, actions);
};

/** Diagnoses a non-source connector (JDBC sinks, or anything not in the config): a FAILED task just needs a restart. */
export const diagnoseSinkConnector = ({
  connectorName,
  connectorStatus,
}: {
  connectorName: string;
  connectorStatus: ConnectorStatus | null | undefined;
}): SinkDiagnosis => {
  const identity = { connectorName };

  if (!connectorStatus) {
    return buildResult(identity, [DOCTOR_ISSUE.CONNECTOR_MISSING], [DOCTOR_ACTION.SYNC_CONNECTOR]);
  }

  const connectorState = connectorStatus.connector?.state;
  if (connectorState === CONNECTOR_STATE.PAUSED) {
    return buildResult(identity, [DOCTOR_ISSUE.CONNECTOR_PAUSED], [DOCTOR_ACTION.RESUME_CONNECTOR]);
  }

  const issues: DoctorIssue[] = [];
  if (connectorState === CONNECTOR_STATE.FAILED) issues.push(DOCTOR_ISSUE.CONNECTOR_FAILED);
  if (hasFailedTask(connectorStatus)) issues.push(DOCTOR_ISSUE.TASK_FAILED);

  const actions: DoctorAction[] = issues.length > 0 ? [DOCTOR_ACTION.RESTART_CONNECTOR] : [];
  return buildResult(identity, issues, actions);
};

/**
 * Diagnoses the Connect worker internal topics. A `delete` cleanup policy on the
 * offsets/config/status topic makes the worker exit on its next restart.
 *
 * @param topicPolicies null when the check could not run (no broker credentials) — reported as skipped, not unhealthy.
 */
export const diagnoseInternalTopics = (topicPolicies: TopicPolicy[] | null | undefined): TopicsDiagnosis => {
  if (!Array.isArray(topicPolicies)) {
    return { healthy: true, skipped: true, issues: [], actions: [], topics: [] };
  }

  const issues: DoctorIssue[] = [];
  const actions: TopicAction[] = [];

  for (const policy of topicPolicies) {
    if (!policy.exists) {
      issues.push(DOCTOR_ISSUE.TOPIC_MISSING);
      continue;
    }
    if (policy.cleanupPolicy !== REQUIRED_CLEANUP_POLICY) {
      issues.push(DOCTOR_ISSUE.TOPIC_POLICY_DRIFT);
      actions.push({ action: DOCTOR_ACTION.COMPACT_TOPIC, topic: policy.topic, policy: REQUIRED_CLEANUP_POLICY });
    }
  }

  return { healthy: issues.length === 0, skipped: false, issues, actions, topics: topicPolicies };
};

/** True for an unhealthy item whose issues will clear on their own and need no action. */
export const isTransientOnly = (item: DiagnosedItem): boolean =>
  !item.healthy && item.actions.length === 0 && item.issues.every((issue) => TRANSIENT_ISSUES.includes(issue));

/** Rolls the per-item diagnoses into one verdict. */
export const summarizeDiagnoses = ({
  sources = [],
  sinks = [],
  topics,
}: {
  sources?: DiagnosedItem[];
  sinks?: DiagnosedItem[];
  topics?: Pick<TopicsDiagnosis, 'healthy' | 'actions'> | null;
}): DiagnosisSummary => {
  const items = [...sources, ...sinks];
  const unhealthyItems = items.filter((item) => !item.healthy);
  const topicsHealthy = topics ? topics.healthy : true;
  const plannedActions = items.reduce((total, item) => total + item.actions.length, 0) + (topics?.actions?.length || 0);
  const nonTransientIssues = unhealthyItems.filter((item) => !isTransientOnly(item)).length;

  return {
    healthy: unhealthyItems.length === 0 && topicsHealthy,
    totalSources: sources.length,
    totalSinks: sinks.length,
    unhealthySources: sources.filter((item) => !item.healthy).length,
    unhealthySinks: sinks.filter((item) => !item.healthy).length,
    topicsHealthy,
    plannedActions,
    nonTransientIssues,
    transientOnly: unhealthyItems.length > 0 && nonTransientIssues === 0 && topicsHealthy,
  };
};

/**
 * Exit code of a check-mode verdict. A transient-only verdict (deploy teardown in
 * progress) exits 0 so a scheduled check does not go red on every deploy; `--strict`
 * turns any unhealthy verdict into exit 2.
 */
export const resolveExitCode = (
  summary: Pick<DiagnosisSummary, 'healthy' | 'transientOnly'>,
  { strict = false }: { strict?: boolean } = {},
): number => {
  if (summary.healthy) {
    return DOCTOR_EXIT_CODE.HEALTHY;
  }
  if (strict) {
    return DOCTOR_EXIT_CODE.UNHEALTHY;
  }
  return summary.transientOnly ? DOCTOR_EXIT_CODE.HEALTHY : DOCTOR_EXIT_CODE.UNHEALTHY;
};
