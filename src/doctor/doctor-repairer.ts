import { logger } from '../logger/logger.js';
import type { KafkaConnectService } from '../services/kafka-connect-service.js';
import type { ConnectorStatus } from '../types.js';
import { isTransientOnly } from './diagnosis.js';
import {
  CONNECTOR_STATE,
  DEFAULT_VERIFY_TIMEOUT_MS,
  DOCTOR_ACTION,
  DOCTOR_SKIP_REASON,
  DOCTOR_WRITE_THROTTLE_MS,
  SLOT_STATE,
  VERIFY_POLL_INTERVAL_MS,
  type DoctorAction,
} from './doctor.consts.js';
import type { DoctorAuditor } from './doctor-auditor.js';
import type {
  DiagnosedItem,
  DoctorAudit,
  DoctorClock,
  RepairResults,
  SinkAuditItem,
  SlotInspectorPort,
  SourceAuditItem,
  TopicCheckerPort,
  Verification,
} from './doctor.types.js';

/** The Connect REST calls the repairer makes. */
export type RepairerConnectorService = Pick<KafkaConnectService, 'resumeConnector' | 'restartConnectorWithTasks'>;

/** The auditor calls the repairer makes while verifying. */
export type RepairerAuditor = Pick<DoctorAuditor, 'audit' | 'auditInternalTopics'>;

export interface DoctorRepairerOptions {
  connectorService: RepairerConnectorService;
  inspector: SlotInspectorPort;
  topicChecker: TopicCheckerPort | null;
  auditor: RepairerAuditor;
  clock: DoctorClock;
  verifyTimeoutMs?: number;
  /** Execute resume_connector actions (off: a pause may be deliberate). */
  resumePaused?: boolean;
}

type ConnectorItem = (SourceAuditItem | SinkAuditItem) & DiagnosedItem;

const messageOf = (error: unknown): string | undefined =>
  error instanceof Error ? error.message : error === undefined || error === null ? undefined : String(error);

const allTasksRunning = (status: ConnectorStatus | null | undefined): boolean =>
  (status?.tasks || []).length > 0 && (status?.tasks || []).every((task) => task.state === CONNECTOR_STATE.RUNNING);

const isConnectorRunning = (status: ConnectorStatus | null | undefined): boolean =>
  status?.connector?.state === CONNECTOR_STATE.RUNNING && allTasksRunning(status);

/**
 * A restarted source is back once it owns an ACTIVE slot with RUNNING tasks. The
 * heartbeat only resumes after the re-snapshot, so it is reported but not required.
 */
const isSourceRecovered = (item: SourceAuditItem): boolean =>
  item.slotState === SLOT_STATE.ACTIVE && isConnectorRunning(item.connectorStatus);

/** Applies the repair plan produced by the auditor and verifies the outcome. */
export class DoctorRepairer {
  readonly connectorService: RepairerConnectorService;
  readonly inspector: SlotInspectorPort;
  readonly topicChecker: TopicCheckerPort | null;
  readonly auditor: RepairerAuditor;
  readonly clock: DoctorClock;
  readonly verifyTimeoutMs: number;
  readonly resumePaused: boolean;

  constructor({
    connectorService,
    inspector,
    topicChecker,
    auditor,
    clock,
    verifyTimeoutMs = DEFAULT_VERIFY_TIMEOUT_MS,
    resumePaused = false,
  }: DoctorRepairerOptions) {
    this.connectorService = connectorService;
    this.inspector = inspector;
    this.topicChecker = topicChecker;
    this.auditor = auditor;
    this.clock = clock;
    this.verifyTimeoutMs = verifyTimeoutMs;
    this.resumePaused = resumePaused;
  }

  // ---------------------------------------------------------------------------
  // Repair — order matters: topics first (so the worker survives its next restart),
  // then slots (the connector must find no slot), then sources, then sinks.
  // ---------------------------------------------------------------------------

  async repair(audit: DoctorAudit): Promise<RepairResults> {
    logger.info('🔧 Applying repair plan (%s actions)', audit.summary.plannedActions);
    const results: RepairResults = { topics: [], slots: [], resumed: [], restarted: [], skipped: [], errors: [] };

    await this.repairTopics(audit, results);
    await this.repairSlots(audit, results);
    await this.repairConnectors([...audit.sources, ...audit.sinks], results);

    return results;
  }

  async repairTopics(audit: DoctorAudit, results: RepairResults): Promise<void> {
    const byTopic = new Map((audit.topics.topics || []).map((policy) => [policy.topic, policy]));
    for (const action of audit.topics.actions || []) {
      try {
        if (!this.topicChecker) {
          throw new Error('No Kafka broker access to compact the topic');
        }
        results.topics.push(await this.topicChecker.compact(action.topic, byTopic.get(action.topic)?.dynamicEntries));
      } catch (error) {
        logger.error('Failed to compact topic %s: %s', action.topic, messageOf(error));
        results.errors.push({ action: action.action, topic: action.topic, error: messageOf(error) });
      }
    }
  }

  async repairSlots(audit: DoctorAudit, results: RepairResults): Promise<void> {
    for (const item of audit.sources.filter((source) => source.actions.includes(DOCTOR_ACTION.DROP_SLOT))) {
      try {
        results.slots.push(await this.inspector.dropSlot(item.target.dbConfig, item.slotName));
      } catch (error) {
        logger.error('Failed to drop slot %s: %s', item.slotName, messageOf(error));
        results.errors.push({ action: DOCTOR_ACTION.DROP_SLOT, slotName: item.slotName, error: messageOf(error) });
      }
    }
  }

  async repairConnectors(items: ConnectorItem[], results: RepairResults): Promise<void> {
    for (const item of items) {
      for (const action of item.actions) {
        await this.applyConnectorAction(item.connectorName, action, results);
      }
    }
  }

  /**
   * Executes one planned connector action through the Connect REST API.
   *
   * - restart_connector: always executed - a FAILED task or a freshly dropped slot needs it.
   * - resume_connector: executed only with --resume-paused. PAUSED is the one state an
   *   operator sets on purpose (e.g. `stopAll` for a migration window), so resuming
   *   blindly could re-enable CDC mid-schema-change.
   * - sync_connector: never executed here - the doctor repairs registered connectors and
   *   leaves (re)creation to --sync, which owns the connector configuration.
   * - drop_slot / compact_topic: handled earlier by repairSlots / repairTopics.
   * Skipped actions are recorded with a reason so the report explains the residual state.
   */
  async applyConnectorAction(connectorName: string, action: DoctorAction, results: RepairResults): Promise<void> {
    try {
      if (action === DOCTOR_ACTION.RESUME_CONNECTOR && !this.resumePaused) {
        logger.warn('Not resuming paused connector %s: %s', connectorName, DOCTOR_SKIP_REASON.NEEDS_RESUME_FLAG);
        results.skipped.push({ connectorName, action, reason: DOCTOR_SKIP_REASON.NEEDS_RESUME_FLAG });
        return;
      }
      if (action === DOCTOR_ACTION.RESUME_CONNECTOR) {
        await this.connectorService.resumeConnector(connectorName);
        results.resumed.push(connectorName);
      } else if (action === DOCTOR_ACTION.RESTART_CONNECTOR) {
        await this.connectorService.restartConnectorWithTasks(connectorName);
        results.restarted.push(connectorName);
      } else if (action === DOCTOR_ACTION.SYNC_CONNECTOR) {
        logger.warn('Skipping %s: %s', connectorName, DOCTOR_SKIP_REASON.NEEDS_SYNC);
        results.skipped.push({ connectorName, action, reason: DOCTOR_SKIP_REASON.NEEDS_SYNC });
        return;
      } else {
        return;
      }
      await this.clock.sleep(DOCTOR_WRITE_THROTTLE_MS);
    } catch (error) {
      logger.error('Failed to %s %s: %s', action, connectorName, messageOf(error));
      results.errors.push({ action, connectorName, error: messageOf(error) });
    }
  }

  // ---------------------------------------------------------------------------
  // Verify
  // ---------------------------------------------------------------------------

  /**
   * Waits (up to verifyTimeoutMs) for the connectors the repair touched to come
   * back, then judges the whole environment: touched connectors recovered, nothing
   * else unhealthy beyond transient issues, internal topics compact.
   */
  async verify(repairResults: RepairResults): Promise<Verification> {
    const touched = new Set([...repairResults.restarted, ...repairResults.resumed]);
    const deadline = this.clock.now() + this.verifyTimeoutMs;
    logger.info(
      '⏳ Verifying recovery of %s connector(s) (timeout %ss)',
      touched.size,
      Math.round(this.verifyTimeoutMs / 1000),
    );

    // The topic policy cannot change while we poll — check it once after the repair.
    const topics = await this.auditor.auditInternalTopics();
    let latest = await this.auditor.audit({ topics });
    while (this.pendingConnectors(latest, touched).length > 0 && this.clock.now() < deadline) {
      await this.clock.sleep(VERIFY_POLL_INTERVAL_MS);
      latest = await this.auditor.audit({ topics });
    }

    const pending = this.pendingConnectors(latest, touched);
    const blocking = this.blockingConnectors(latest, touched);
    const recovered = pending.length === 0 && blocking.length === 0 && latest.topics.healthy;
    logger.info(
      recovered
        ? '✅ Recovery verified'
        : `⚠️ Recovery incomplete: pending=[${pending.join(', ')}] blocking=[${blocking.join(', ')}]`,
    );
    return { recovered, pending, blocking, audit: latest, timeoutMs: this.verifyTimeoutMs };
  }

  /** Touched connectors that have not come back yet. */
  pendingConnectors(audit: DoctorAudit, touched: Set<string>): string[] {
    const pendingSources = audit.sources
      .filter((item) => touched.has(item.connectorName) && !isSourceRecovered(item))
      .map((item) => item.connectorName);
    const pendingSinks = audit.sinks
      .filter((item) => touched.has(item.connectorName) && !isConnectorRunning(item.connectorStatus))
      .map((item) => item.connectorName);
    return [...pendingSources, ...pendingSinks];
  }

  /** Untouched connectors that are unhealthy for a non-transient reason (e.g. need --sync, restart failed). */
  blockingConnectors(audit: DoctorAudit, touched: Set<string>): string[] {
    return [...audit.sources, ...audit.sinks]
      .filter((item) => !touched.has(item.connectorName) && !item.healthy && !isTransientOnly(item))
      .map((item) => item.connectorName);
  }
}
