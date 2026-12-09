import type { EnvironmentInfo } from '../environment/environment-detector.js';
import { logger } from '../logger/logger.js';
import type { KafkaConnectService } from '../services/kafka-connect-service.js';
import type { Credentials } from '../types.js';
import { diagnoseInternalTopics } from '../doctor/diagnosis.js';
import { DoctorAuditor } from '../doctor/doctor-auditor.js';
import { DoctorRepairer } from '../doctor/doctor-repairer.js';
import {
  buildDoctorResult,
  logAudit,
  writeDoctorReport,
  type BuildDoctorResultInput,
  type DoctorResult,
} from '../doctor/doctor-report.js';
import {
  CONNECT_RECOVERY_POLL_INTERVAL_MS,
  DEFAULT_CONNECT_RECOVERY_TIMEOUT_MS,
  DEFAULT_HEARTBEAT_THRESHOLD_MINUTES,
  DEFAULT_VERIFY_TIMEOUT_MS,
  DOCTOR_ENV,
  DOCTOR_MODE,
  type DoctorMode,
} from '../doctor/doctor.consts.js';
import type {
  DoctorAudit,
  DoctorClock,
  DoctorEnv,
  RepairResults,
  SlotInspectorPort,
  TopicCheckerPort,
  Verification,
} from '../doctor/doctor.types.js';
import { KafkaTopicPolicyChecker } from '../doctor/kafka-topic-policy.js';
import { SlotInspector, type DoctorSsl } from '../doctor/slot-inspector.js';
import { Operation, type OperationContext } from './operation.js';

function readPositiveNumber(env: DoctorEnv, name: string, fallback: number): number;
function readPositiveNumber(env: DoctorEnv, name: string, fallback: null): number | null;
function readPositiveNumber(env: DoctorEnv, name: string, fallback: number | null): number | null {
  const value = Number(env[name]);
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

const messageOf = (error: unknown): string | undefined =>
  error instanceof Error ? error.message : error === undefined || error === null ? undefined : String(error);

/**
 * pg `ssl` option resolution. Mirrors the snapshot signaler, with a deployed-environment
 * default: managed PostgreSQL services commonly force SSL, while a local compose database has
 * none. Certificate verification is opt-in via DB_SSL_REJECT_UNAUTHORIZED=true (needs the
 * provider's CA in the trust store, e.g. NODE_EXTRA_CA_CERTS). The inspector still falls
 * back to plain TCP when the server refuses SSL.
 */
export const resolveDbSsl = (
  environment: Pick<EnvironmentInfo, 'isAws'> | null | undefined,
  env: DoctorEnv = process.env,
): DoctorSsl => {
  const isDisabled = env.DB_SSL === 'false' || env.DB_CONNECTION_WITH_NO_SSL === 'true';
  const isEnabled = env.DB_SSL === 'true' || env.DB_CONNECTION_WITH_NO_SSL === 'false';
  const isNonDeployedWithoutExplicitSsl = !isEnabled && !environment?.isAws;
  if (isDisabled || isNonDeployedWithoutExplicitSsl) {
    return false;
  }
  return { rejectUnauthorized: env.DB_SSL_REJECT_UNAUTHORIZED === 'true' };
};

const defaultClock: DoctorClock = {
  now: () => Date.now(),
  sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
};

export type CreateInspector = (deps: { environment: EnvironmentInfo }) => SlotInspectorPort;
export type CreateTopicChecker = (deps: { credentials: Partial<Credentials> }) => TopicCheckerPort | null;

const defaultCreateInspector: CreateInspector = ({ environment }) =>
  new SlotInspector({ ssl: resolveDbSsl(environment) });

const defaultCreateTopicChecker: CreateTopicChecker = ({ credentials }) =>
  KafkaTopicPolicyChecker.fromCredentials(credentials.application || {});

export interface DoctorOperationOptions {
  createInspector?: CreateInspector;
  createTopicChecker?: CreateTopicChecker;
  clock?: DoctorClock;
  env?: DoctorEnv;
}

/** The Connect REST calls the whole doctor makes. */
type DoctorConnectorService = Pick<
  KafkaConnectService,
  | 'isKafkaConnectHealthy'
  | 'getConnectorStatus'
  | 'getExistingConnectors'
  | 'resumeConnector'
  | 'restartConnectorWithTasks'
>;

interface RepairOutcome {
  repairResults: RepairResults | null;
  verification: Verification | null;
  failure: unknown;
}

/**
 * Doctor operation — audits Debezium CDC health end to end (PostgreSQL slots and
 * heartbeat, Connect connector/task state, Connect internal topic policy) and,
 * with --repair, applies the minimal recovery: drop invalidated slots, re-assert
 * cleanup.policy=compact, resume/restart connectors, then verifies streaming resumed.
 *
 * Collaborators are injectable so the orchestration is unit-testable without
 * PostgreSQL, Kafka or a Connect worker.
 */
export class DoctorOperation extends Operation {
  private readonly createInspector: CreateInspector;
  private readonly createTopicChecker: CreateTopicChecker;
  private readonly clock: DoctorClock;
  private readonly env: DoctorEnv;

  constructor({
    createInspector = defaultCreateInspector,
    createTopicChecker = defaultCreateTopicChecker,
    clock = defaultClock,
    env = process.env,
  }: DoctorOperationOptions = {}) {
    super();
    this.createInspector = createInspector;
    this.createTopicChecker = createTopicChecker;
    this.clock = clock;
    this.env = env;
  }

  async execute({ connectorService, config, credentials, environment, args }: OperationContext): Promise<DoctorResult> {
    const mode: DoctorMode = args?.repair ? DOCTOR_MODE.REPAIR : DOCTOR_MODE.CHECK;
    const strict = Boolean(args?.strict);
    const projectName = this.getProjectName(config);
    const flags = [strict ? 'strict' : null, args?.resumePaused ? 'resume-paused' : null].filter(Boolean).join(', ');
    logger.info('🩺 Debezium doctor (%s mode%s) for project %s', mode, flags ? `, ${flags}` : '', projectName);

    const topicChecker = this.safeCreateTopicChecker(credentials);
    if (!(await connectorService.isKafkaConnectHealthy())) {
      await this.recoverCrashLoopingWorker({ connectorService, topicChecker, mode });
    }

    const inspector = this.createInspector({ environment });
    const auditor = new DoctorAuditor({
      connectorService,
      inspector,
      topicChecker,
      config,
      credentials,
      projectName,
      heartbeatThresholdMinutes: readPositiveNumber(
        this.env,
        DOCTOR_ENV.HEARTBEAT_THRESHOLD_MINUTES,
        DEFAULT_HEARTBEAT_THRESHOLD_MINUTES,
      ),
      staleActiveRestartMinutes: readPositiveNumber(this.env, DOCTOR_ENV.STALE_ACTIVE_RESTART_MINUTES, null),
    });

    const audit = await auditor.audit();
    logAudit(audit);

    if (mode === DOCTOR_MODE.CHECK || audit.summary.healthy) {
      return this.finish({ audit, repairResults: null, verification: null, environment, mode, strict });
    }

    const repairer = new DoctorRepairer({
      connectorService,
      inspector,
      topicChecker,
      auditor,
      clock: this.clock,
      verifyTimeoutMs: readPositiveNumber(this.env, DOCTOR_ENV.VERIFY_TIMEOUT_MS, DEFAULT_VERIFY_TIMEOUT_MS),
      resumePaused: Boolean(args?.resumePaused),
    });
    const { repairResults, verification, failure } = await this.runRepair(repairer, audit);
    const result = this.finish({ audit, repairResults, verification, environment, mode, strict });
    if (failure) {
      throw failure;
    }
    return result;
  }

  /**
   * Runs repair then verification, capturing a mid-flight failure instead of
   * letting it escape. A --repair run has already dropped slots and restarted
   * connectors by then, and verify() re-audits a just-restarted worker dozens
   * of times, so one transient Connect REST error must not cost the operator
   * the report of what was changed. The error is still rethrown after the
   * report is written.
   */
  async runRepair(repairer: DoctorRepairer, audit: DoctorAudit): Promise<RepairOutcome> {
    let repairResults: RepairResults | null = null;
    try {
      repairResults = await repairer.repair(audit);
      return { repairResults, verification: await repairer.verify(repairResults), failure: null };
    } catch (error) {
      logger.error('Doctor repair did not complete: %s', messageOf(error));
      return { repairResults, verification: null, failure: error };
    }
  }

  /**
   * A worker whose internal topics drifted off `compact` exits on boot, so the REST API never
   * comes up and the normal audit cannot start. In repair mode, fix the topics straight through
   * the Kafka admin API and wait for the next worker to boot before auditing.
   */
  async recoverCrashLoopingWorker({
    connectorService,
    topicChecker,
    mode,
  }: {
    connectorService: DoctorConnectorService;
    topicChecker: TopicCheckerPort | null;
    mode: DoctorMode;
  }): Promise<void> {
    const unreachable = 'Kafka Connect REST API is not reachable — the doctor cannot audit or repair connectors';
    if (mode !== DOCTOR_MODE.REPAIR || !topicChecker) {
      throw new Error(unreachable);
    }
    const diagnosis = diagnoseInternalTopics(await topicChecker.describe());
    if (diagnosis.actions.length === 0) {
      throw new Error(unreachable);
    }
    logger.warn('Connect is down and its internal topics drifted — compacting them before the audit');
    const byTopic = new Map(diagnosis.topics.map((policy) => [policy.topic, policy]));
    for (const action of diagnosis.actions) {
      await topicChecker.compact(action.topic, byTopic.get(action.topic)?.dynamicEntries);
    }
    await this.waitForConnect(connectorService);
  }

  async waitForConnect(connectorService: Pick<KafkaConnectService, 'isKafkaConnectHealthy'>): Promise<void> {
    const timeoutMs = readPositiveNumber(
      this.env,
      DOCTOR_ENV.CONNECT_RECOVERY_TIMEOUT_MS,
      DEFAULT_CONNECT_RECOVERY_TIMEOUT_MS,
    );
    const deadline = this.clock.now() + timeoutMs;
    while (this.clock.now() < deadline) {
      if (await connectorService.isKafkaConnectHealthy()) {
        logger.info('Kafka Connect REST API is back — continuing with the audit');
        return;
      }
      await this.clock.sleep(CONNECT_RECOVERY_POLL_INTERVAL_MS);
    }
    throw new Error(`Kafka Connect REST API did not come back within ${timeoutMs} ms after the topic pre-flight`);
  }

  safeCreateTopicChecker(credentials: Partial<Credentials>): TopicCheckerPort | null {
    try {
      return this.createTopicChecker({ credentials });
    } catch (error) {
      logger.warn('Skipping internal topic check: %s', messageOf(error));
      return null;
    }
  }

  finish(input: BuildDoctorResultInput): DoctorResult {
    const result = buildDoctorResult(input);
    writeDoctorReport(result, this.env[DOCTOR_ENV.REPORT_PATH]);
    return result;
  }
}
