import { writeFileSync } from 'node:fs';
import { logger } from '../logger/logger.js';
import type { EnvironmentInfo } from '../environment/environment-detector.js';
import { resolveExitCode } from './diagnosis.js';
import { DOCTOR_EXIT_CODE, DOCTOR_MODE, REQUIRED_CLEANUP_POLICY, type DoctorMode } from './doctor.consts.js';
import type {
  DiagnosisSummary,
  DoctorAudit,
  Heartbeat,
  RepairResults,
  SinkAuditItem,
  SlotRow,
  SourceAuditItem,
  TopicsDiagnosis,
  Verification,
} from './doctor.types.js';

const OPERATION_NAME = 'doctor';
const TAG_OK = '[OK]';
const TAG_UNHEALTHY = '[UNHEALTHY]';
const TAG_TOPIC = '[TOPIC]';

const firstLine = (text: string | undefined): string | undefined => (text ? String(text).split('\n')[0] : undefined);

const exitCodeForRecovery = (recovered: boolean): number =>
  recovered ? DOCTOR_EXIT_CODE.HEALTHY : DOCTOR_EXIT_CODE.UNHEALTHY;

const describeSlot = (item: SourceAuditItem): string =>
  item.slot
    ? `slot=${item.slotState} lag=${item.slot.lag_bytes ?? 'n/a'}B restart_lsn=${item.slot.restart_lsn ?? 'NULL'}`
    : `slot=${item.slotState ?? 'unknown'}`;

const describeHeartbeat = (item: SourceAuditItem): string =>
  item.heartbeat?.exists ? `heartbeat=${item.heartbeat.minutesSinceHeartbeat ?? 'n/a'}min` : 'heartbeat=table-missing';

const describeTasks = (item: SourceAuditItem): string =>
  (item.connectorStatus?.tasks || []).map((task) => task.state).join(',') || 'none';

/** Logs one line per source, unhealthy sink and internal topic. */
export const logAudit = (audit: DoctorAudit): void => {
  for (const item of audit.sources) {
    const facts = `${describeSlot(item)} ${describeHeartbeat(item)} tasks=${describeTasks(item)}`;
    if (item.healthy) {
      logger.info(`${TAG_OK} ${item.serviceName} [${facts}]`);
    } else {
      logger.warn(
        `${TAG_UNHEALTHY} ${item.serviceName} [${facts}] issues=${item.issues.join(',')} actions=${item.actions.join(',') || 'none'}`,
      );
    }
  }
  for (const item of audit.sinks.filter((sink) => !sink.healthy)) {
    logger.warn(
      `${TAG_UNHEALTHY} ${item.connectorName} issues=${item.issues.join(',')} actions=${item.actions.join(',')}`,
    );
  }
  if (audit.topics.skipped) {
    logger.info(`${TAG_TOPIC} internal topic check skipped`);
  } else {
    for (const policy of audit.topics.topics) {
      const state = policy.exists ? `cleanup.policy=${policy.cleanupPolicy}` : 'MISSING';
      const isCompact = policy.exists && policy.cleanupPolicy === REQUIRED_CLEANUP_POLICY;
      logger.info(`${TAG_TOPIC} ${isCompact ? TAG_OK : TAG_UNHEALTHY} ${policy.topic}: ${state}`);
    }
  }
  logger.info('Summary: %o', audit.summary);
};

export interface SanitizedTask {
  id: number;
  state: string;
  trace?: string;
}

export interface SanitizedSource {
  serviceName: string;
  connectorName: string;
  slotName: string;
  healthy: boolean;
  issues: string[];
  actions: string[];
  slotState?: string;
  slot?: SlotRow | null;
  heartbeat?: Heartbeat;
  maxSlotWalKeepSize?: string | null;
  connectorState: string | null;
  tasks: SanitizedTask[];
  error?: string;
}

export interface SanitizedSink {
  connectorName: string;
  healthy: boolean;
  issues: string[];
  actions: string[];
  connectorState: string | null;
  tasks: SanitizedTask[];
  error?: string;
}

export interface SanitizedAudit {
  summary: DiagnosisSummary;
  sources: SanitizedSource[];
  sinks: SanitizedSink[];
  topics: TopicsDiagnosis;
}

const sanitizeSource = (item: SourceAuditItem): SanitizedSource => ({
  serviceName: item.serviceName,
  connectorName: item.connectorName,
  slotName: item.slotName,
  healthy: item.healthy,
  issues: item.issues,
  actions: item.actions,
  slotState: item.slotState,
  slot: item.slot,
  heartbeat: item.heartbeat,
  maxSlotWalKeepSize: item.maxSlotWalKeepSize,
  connectorState: item.connectorStatus?.connector?.state ?? null,
  tasks: (item.connectorStatus?.tasks || []).map((task) => ({
    id: task.id,
    state: task.state,
    trace: firstLine(task.trace),
  })),
  error: item.error,
});

const sanitizeSink = (item: SinkAuditItem): SanitizedSink => ({
  connectorName: item.connectorName,
  healthy: item.healthy,
  issues: item.issues,
  actions: item.actions,
  connectorState: item.connectorStatus?.connector?.state ?? null,
  tasks: (item.connectorStatus?.tasks || []).map((task) => ({ id: task.id, state: task.state })),
  error: item.error,
});

/** Report-safe view of an audit: no database credentials, traces cut to one line. */
export const sanitizeAudit = (audit: DoctorAudit): SanitizedAudit => ({
  summary: audit.summary,
  sources: audit.sources.map(sanitizeSource),
  sinks: audit.sinks.map(sanitizeSink),
  topics: audit.topics,
});

export type DoctorResult = {
  operation: 'doctor';
  mode: DoctorMode;
  strict: boolean;
  healthy: boolean;
  exitCode: number;
  environment: string;
  summary: DiagnosisSummary;
  audit: SanitizedAudit;
  repair: RepairResults | null;
  verification: {
    recovered: boolean;
    pending: string[];
    blocking: string[];
    audit: SanitizedAudit;
  } | null;
};

export interface BuildDoctorResultInput {
  audit: DoctorAudit;
  repairResults: RepairResults | null;
  verification: Verification | null;
  environment: Pick<EnvironmentInfo, 'name'>;
  mode?: DoctorMode;
  strict?: boolean;
}

/**
 * Builds the operation result. `healthy`, `summary.healthy` and `exitCode` always
 * agree: in repair mode they follow the verification verdict, in check mode the
 * audit (with transient-only verdicts exiting 0 unless strict).
 */
export const buildDoctorResult = ({
  audit,
  repairResults,
  verification,
  environment,
  mode,
  strict,
}: BuildDoctorResultInput): DoctorResult => {
  const finalAudit = verification?.audit || audit;
  const healthy = verification ? verification.recovered : audit.summary.healthy;
  const exitCode = verification
    ? exitCodeForRecovery(verification.recovered)
    : resolveExitCode(audit.summary, { strict });

  return {
    operation: OPERATION_NAME,
    mode: mode ?? DOCTOR_MODE.CHECK,
    strict: Boolean(strict),
    healthy,
    exitCode,
    environment: environment.name,
    summary: { ...finalAudit.summary, healthy },
    audit: sanitizeAudit(audit),
    repair: repairResults,
    verification: verification
      ? {
          recovered: verification.recovered,
          pending: verification.pending,
          blocking: verification.blocking,
          audit: sanitizeAudit(verification.audit),
        }
      : null,
  };
};

/** Writes the JSON report when a path is configured; never fails the operation. */
export const writeDoctorReport = (result: DoctorResult, reportPath: string | undefined): void => {
  if (!reportPath) {
    return;
  }
  try {
    writeFileSync(reportPath, JSON.stringify(result, null, 2));
    logger.info('Doctor report written to %s', reportPath);
  } catch (error) {
    logger.warn('Could not write doctor report to %s: %s', reportPath, error instanceof Error ? error.message : error);
  }
};
