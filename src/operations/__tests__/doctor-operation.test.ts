import { describe, it } from 'vitest';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { DoctorOperation, resolveDbSsl } from '../doctor-operation.js';
import type { OperationArgs, OperationContext } from '../operation.js';
import { DOCTOR_ACTION, DOCTOR_ENV, DOCTOR_EXIT_CODE, DOCTOR_ISSUE, SLOT_STATE } from '../../doctor/doctor.consts.js';
import type {
  Heartbeat,
  SlotInspectorPort,
  SlotRow,
  TopicCheckerPort,
  TopicConfigEntry,
  TopicPolicy,
} from '../../doctor/doctor.types.js';
import type { EnvironmentInfo } from '../../environment/environment-detector.js';
import type { KafkaConnectService } from '../../services/kafka-connect-service.js';
import type { ConnectorStatus, Credentials, ExtendedConfig } from '../../types.js';
import { logger } from '../../logger/logger.js';

logger.level = 'silent';

const SOURCE = 'proj-source-workflow_service-all-events';
const SLOT = 'dbz_slot_proj_workflow_service_all';
const SINK = 'proj-sink-deals-from-workflow_service-to-company_service';
const DB_PASSWORD = 'db-secret';

const config = {
  kafka_connect: {
    kafka_connect_url: 'http://connect:8083',
    db_host: 'db',
    db_port: '5432',
    db_user: 'master',
    db_password: DB_PASSWORD,
  },
  applicationCredentials: { project_name: 'proj' },
  connectors: {
    workflow_service: {
      connector_name: 'proj-workflow-all-events-connector',
      db_name: 'workflow_service',
      tables: ['deals'],
      db_host: 'db',
      db_port: '5432',
      db_user: 'master',
      db_password: DB_PASSWORD,
    },
    company_service: { db_name: 'company_service' },
  },
} as ExtendedConfig;
const credentials: Credentials = { application: { project_name: 'proj', kafka_url: 'kafka:9092' }, databases: {} };
const environment = { name: 'Test Environment', isAws: false, isLocal: true } as EnvironmentInfo;

const runningStatus = (): ConnectorStatus => ({
  connector: { state: 'RUNNING' },
  tasks: [{ id: 0, state: 'RUNNING' }],
});
const pausedStatus = (): ConnectorStatus => ({ connector: { state: 'PAUSED' }, tasks: [{ id: 0, state: 'PAUSED' }] });
const failedStatus = (): ConnectorStatus => ({
  connector: { state: 'RUNNING' },
  tasks: [{ id: 0, state: 'FAILED', trace: 'ConnectException: Unable to obtain valid replication slot\n  at ...' }],
});
const lostSlot = (): SlotRow => ({
  slot_name: SLOT,
  active: false,
  wal_status: 'lost',
  restart_lsn: null,
  confirmed_flush_lsn: '1/1',
  lag_bytes: 1,
});
const activeSlot = (): SlotRow => ({
  slot_name: SLOT,
  active: true,
  wal_status: 'reserved',
  restart_lsn: '1/1',
  confirmed_flush_lsn: '1/2',
  lag_bytes: 0,
});
const staleHeartbeat = (): Heartbeat => ({ exists: true, lastHeartbeat: null, minutesSinceHeartbeat: 4700 });
const freshHeartbeat = (): Heartbeat => ({ exists: true, lastHeartbeat: null, minutesSinceHeartbeat: 0.2 });
const compactTopics = (): TopicPolicy[] => [
  { topic: 'connect-offsets', exists: true, cleanupPolicy: 'compact', dynamicEntries: [] },
];

type Call = [string, ...unknown[]];

interface WorldOptions {
  sourceStatus?: ConnectorStatus | null;
  sinkStatus?: ConnectorStatus | null;
  slot?: SlotRow | null;
  heartbeat?: Heartbeat;
  topicPolicies?: TopicPolicy[];
  restartError?: Error | null;
  recoverOnRestart?: boolean;
  sinkStatusError?: Error | null;
  /** Thrown by getExistingConnectors from the second call on, i.e. during verify, not the first audit. */
  existingConnectorsError?: Error | null;
  /** A boolean, or a sequence of answers for successive health checks (the last one sticks). */
  connectHealthy?: boolean | boolean[];
  env?: Record<string, string | undefined>;
}

/**
 * Builds the collaborators as in-memory fakes sharing one call log. `world` is
 * mutable so a fake restart can flip the environment to "recovered". The clock
 * advances one minute per `now()` call so verify loops end without real waiting.
 */
const buildWorld = ({
  sourceStatus = failedStatus(),
  sinkStatus = runningStatus(),
  slot = lostSlot(),
  heartbeat = staleHeartbeat(),
  topicPolicies = compactTopics(),
  restartError = null,
  recoverOnRestart = true,
  sinkStatusError = null,
  existingConnectorsError = null,
  connectHealthy = true,
  env = {},
}: WorldOptions = {}) => {
  const calls: Call[] = [];
  const world: {
    statuses: Record<string, ConnectorStatus | null>;
    slot: SlotRow | null;
    heartbeat: Heartbeat;
    topicPolicies: TopicPolicy[];
  } = { statuses: { [SOURCE]: sourceStatus, [SINK]: sinkStatus }, slot, heartbeat, topicPolicies };
  let existingConnectorsCalls = 0;
  const healthAnswers = Array.isArray(connectHealthy) ? [...connectHealthy] : [connectHealthy];

  const connectorService = {
    async isKafkaConnectHealthy() {
      calls.push(['health']);
      return (healthAnswers.length > 1 ? healthAnswers.shift() : healthAnswers[0]) as boolean;
    },
    async getExistingConnectors() {
      existingConnectorsCalls += 1;
      if (existingConnectorsError && existingConnectorsCalls > 1) throw existingConnectorsError;
      return [SOURCE, SINK];
    },
    async getConnectorStatus(name: string) {
      if (name === SINK && sinkStatusError) throw sinkStatusError;
      return world.statuses[name] ?? null;
    },
    async restartConnectorWithTasks(name: string) {
      calls.push(['restart', name]);
      if (restartError) throw restartError;
      if (recoverOnRestart) {
        world.statuses[name] = runningStatus();
        if (name === SOURCE) world.slot = activeSlot();
      }
      return true;
    },
    async resumeConnector(name: string) {
      calls.push(['resume', name]);
      if (recoverOnRestart) {
        world.statuses[name] = runningStatus();
        if (name === SOURCE) world.slot = activeSlot();
      }
      return true;
    },
  };

  const inspector: SlotInspectorPort = {
    async inspect(_dbConfig, { slotName }) {
      calls.push(['inspect', slotName]);
      return { slot: world.slot, heartbeat: world.heartbeat, maxSlotWalKeepSize: '5000' };
    },
    async dropSlot(_dbConfig, slotName) {
      calls.push(['drop', slotName]);
      world.slot = null;
      return { slotName, dropped: true };
    },
  };

  const topicChecker: TopicCheckerPort = {
    async describe() {
      calls.push(['describe']);
      return world.topicPolicies;
    },
    async compact(topic: string, entries?: TopicConfigEntry[]) {
      calls.push(['compact', topic]);
      world.topicPolicies = world.topicPolicies.map((policy) =>
        policy.topic === topic ? { ...policy, cleanupPolicy: 'compact' } : policy,
      );
      return { topic, configEntries: entries };
    },
  };

  let tick = 0;
  const clock = {
    now: () => {
      tick += 1;
      return tick * 60_000;
    },
    sleep: async () => {
      calls.push(['sleep']);
    },
  };
  const operation = new DoctorOperation({
    createInspector: () => inspector,
    createTopicChecker: () => topicChecker,
    clock,
    env,
  });
  const run = (args: Partial<OperationArgs>) =>
    operation.execute({
      connectorService: connectorService as unknown as KafkaConnectService,
      config,
      credentials,
      environment,
      args: { operation: 'doctor', configFile: 'config.yaml', debug: false, ...args },
    } satisfies OperationContext);

  return { run, calls, world };
};

const actionCalls = (calls: Call[]): Call[] =>
  calls.filter(([kind]) => !['inspect', 'describe', 'sleep', 'health'].includes(kind));
const countCalls = (calls: Call[], kind: string): number => calls.filter(([name]) => name === kind).length;

describe('DoctorOperation (check mode)', () => {
  it('diagnoses a lost slot, plans the repair and touches nothing', async () => {
    const { run, calls } = buildWorld();

    const actual = await run({ repair: false });

    assert.equal(actual.mode, 'check');
    assert.equal(actual.healthy, false);
    assert.equal(actual.exitCode, DOCTOR_EXIT_CODE.UNHEALTHY);
    const source = actual.audit.sources[0];
    assert.equal(source.connectorName, SOURCE);
    assert.equal(source.slotState, SLOT_STATE.LOST);
    assert.deepEqual(source.actions, [DOCTOR_ACTION.DROP_SLOT, DOCTOR_ACTION.RESTART_CONNECTOR]);
    assert.equal(source.tasks[0].trace, 'ConnectException: Unable to obtain valid replication slot');
    assert.deepEqual(actionCalls(calls), []);
    assert.equal(actual.repair, null);
  });

  it('never leaks database credentials into the report', async () => {
    const { run } = buildWorld();

    const actual = await run({ repair: false });

    assert.ok(!JSON.stringify(actual).includes(DB_PASSWORD));
  });

  it('exits 0 on a transient-only verdict unless strict', async () => {
    const inactive = { ...activeSlot(), active: false };
    const relaxed = buildWorld({ sourceStatus: runningStatus(), slot: inactive, heartbeat: freshHeartbeat() });
    const strict = buildWorld({ sourceStatus: runningStatus(), slot: inactive, heartbeat: freshHeartbeat() });

    const actualRelaxed = await relaxed.run({ repair: false, strict: false });
    const actualStrict = await strict.run({ repair: false, strict: true });

    assert.equal(actualRelaxed.healthy, false);
    assert.equal(actualRelaxed.summary.transientOnly, true);
    assert.equal(actualRelaxed.exitCode, DOCTOR_EXIT_CODE.HEALTHY);
    assert.equal(actualStrict.exitCode, DOCTOR_EXIT_CODE.UNHEALTHY);
  });

  it('reports an unreadable connector without aborting the run', async () => {
    const { run } = buildWorld({ sinkStatusError: new Error('503 Service Unavailable') });

    const actual = await run({ repair: false });

    const sink = actual.audit.sinks.find((item) => item.connectorName === SINK);
    assert.equal(sink?.healthy, false);
    assert.deepEqual(sink?.issues, [DOCTOR_ISSUE.CONNECTOR_UNREADABLE]);
    assert.deepEqual(sink?.actions, []);
    assert.equal(sink?.error, '503 Service Unavailable');
  });

  it('honours the opt-in stale-active restart threshold from the environment', async () => {
    const { run } = buildWorld({
      sourceStatus: runningStatus(),
      slot: activeSlot(),
      heartbeat: staleHeartbeat(),
      env: { DEBEZIUM_DOCTOR_STALE_ACTIVE_RESTART_MINUTES: '60' },
    });

    const actual = await run({ repair: false });

    assert.deepEqual(actual.audit.sources[0].actions, [DOCTOR_ACTION.RESTART_CONNECTOR]);
  });

  it('fails fast when the Connect REST API is unreachable', async () => {
    const { run } = buildWorld({ connectHealthy: false });

    await assert.rejects(() => run({ repair: false }), /Kafka Connect REST API is not reachable/);
  });
});

describe('DoctorOperation (repair mode)', () => {
  it('repairs in order (topics, slots, sources, sinks) and verifies recovery', async () => {
    const { run, calls } = buildWorld({
      sinkStatus: failedStatus(),
      topicPolicies: [{ topic: 'connect-offsets', exists: true, cleanupPolicy: 'delete', dynamicEntries: [] }],
    });

    const actual = await run({ repair: true });

    assert.deepEqual(actionCalls(calls), [
      ['compact', 'connect-offsets'],
      ['drop', SLOT],
      ['restart', SOURCE],
      ['restart', SINK],
    ]);
    assert.equal(actual.mode, 'repair');
    assert.equal(actual.healthy, true);
    assert.equal(actual.exitCode, DOCTOR_EXIT_CODE.HEALTHY);
    assert.deepEqual(actual.repair?.slots, [{ slotName: SLOT, dropped: true }]);
    assert.deepEqual(actual.repair?.restarted, [SOURCE, SINK]);
    assert.deepEqual(
      actual.repair?.topics.map((topic) => topic.topic),
      ['connect-offsets'],
    );
    assert.equal(actual.verification?.recovered, true);
    assert.equal(actual.summary.healthy, true);
  });

  it('compacts drifted internal topics first when Connect is down, then waits for it and repairs', async () => {
    const { run, calls } = buildWorld({
      connectHealthy: [false, false, true],
      topicPolicies: [{ topic: 'connect-offsets', exists: true, cleanupPolicy: 'delete', dynamicEntries: [] }],
    });

    const actual = await run({ repair: true });

    assert.deepEqual(actionCalls(calls).slice(0, 1), [['compact', 'connect-offsets']]);
    assert.equal(countCalls(calls, 'compact'), 1);
    assert.ok(countCalls(calls, 'health') >= 3);
    assert.equal(actual.mode, 'repair');
    assert.deepEqual(actual.repair?.restarted.includes(SOURCE), true);
  });

  it('still fails when Connect is down and the internal topics are fine', async () => {
    const { run, calls } = buildWorld({ connectHealthy: false });

    await assert.rejects(() => run({ repair: true }), /Kafka Connect REST API is not reachable/);
    assert.equal(countCalls(calls, 'compact'), 0);
  });

  it('fails when Connect stays down after the topic pre-flight', async () => {
    const { run, calls } = buildWorld({
      connectHealthy: false,
      topicPolicies: [{ topic: 'connect-offsets', exists: true, cleanupPolicy: 'delete', dynamicEntries: [] }],
    });

    await assert.rejects(() => run({ repair: true }), /did not come back/);
    assert.equal(countCalls(calls, 'compact'), 1);
  });

  it('writes the report before rethrowing when verification fails mid-flight', async () => {
    const reportPath = join(mkdtempSync(join(tmpdir(), 'doctor-report-')), 'report.json');
    const { run } = buildWorld({
      existingConnectorsError: new Error('Connect REST 503'),
      env: { [DOCTOR_ENV.REPORT_PATH]: reportPath },
    });

    await assert.rejects(() => run({ repair: true }), /Connect REST 503/);

    // The slot was already dropped and the connector restarted — the operator
    // must still get the artifact saying so.
    const report = JSON.parse(readFileSync(reportPath, 'utf8'));
    assert.equal(report.mode, 'repair');
    assert.equal(report.healthy, false);
    assert.equal(report.exitCode, DOCTOR_EXIT_CODE.UNHEALTHY);
    assert.deepEqual(report.repair.slots, [{ slotName: SLOT, dropped: true }]);
    assert.equal(report.verification, null);
  });

  it('does nothing and exits 0 when the audit is already healthy', async () => {
    const { run, calls } = buildWorld({
      sourceStatus: runningStatus(),
      slot: activeSlot(),
      heartbeat: freshHeartbeat(),
    });

    const actual = await run({ repair: true });

    assert.deepEqual(actionCalls(calls), []);
    assert.equal(actual.exitCode, DOCTOR_EXIT_CODE.HEALTHY);
    assert.equal(actual.repair, null);
  });

  it('records a failed restart and reports the environment as not recovered', async () => {
    const { run, calls } = buildWorld({ restartError: new Error('409 Conflict') });

    const actual = await run({ repair: true });

    assert.equal(actual.repair?.errors.length, 1);
    assert.equal(actual.repair?.errors[0].connectorName, SOURCE);
    assert.equal(actual.healthy, false);
    assert.equal(actual.exitCode, DOCTOR_EXIT_CODE.UNHEALTHY);
    assert.deepEqual(actual.verification?.blocking, [SOURCE]);
    assert.equal(countCalls(calls, 'drop'), 1);
  });

  it('leaves a paused connector paused unless --resume-paused is given', async () => {
    const { run, calls } = buildWorld({ sourceStatus: pausedStatus(), slot: lostSlot() });

    const actual = await run({ repair: true });

    assert.deepEqual(actionCalls(calls), [['drop', SLOT]]);
    assert.equal(actual.repair?.resumed.length, 0);
    assert.equal(actual.repair?.skipped[0].connectorName, SOURCE);
    assert.equal(actual.repair?.skipped[0].action, DOCTOR_ACTION.RESUME_CONNECTOR);
    assert.match(actual.repair?.skipped[0].reason, /--resume-paused/);
    assert.deepEqual(actual.verification?.blocking, [SOURCE]);
    assert.equal(actual.exitCode, DOCTOR_EXIT_CODE.UNHEALTHY);
  });

  it('resumes a paused connector on a lost slot with --resume-paused (drop first, then resume)', async () => {
    const { run, calls } = buildWorld({ sourceStatus: pausedStatus(), slot: lostSlot() });

    const actual = await run({ repair: true, resumePaused: true });

    assert.deepEqual(actionCalls(calls), [
      ['drop', SLOT],
      ['resume', SOURCE],
    ]);
    assert.deepEqual(actual.repair?.resumed, [SOURCE]);
    assert.equal(actual.verification?.recovered, true);
    assert.equal(actual.exitCode, DOCTOR_EXIT_CODE.HEALTHY);
  });

  it('does not wait for a connector that only needs --sync', async () => {
    const { run, calls } = buildWorld({
      sourceStatus: null,
      slot: null,
      heartbeat: { exists: false, minutesSinceHeartbeat: null },
    });

    const actual = await run({ repair: true });

    assert.equal(actual.repair?.skipped[0].connectorName, SOURCE);
    assert.equal(actual.repair?.skipped[0].action, DOCTOR_ACTION.SYNC_CONNECTOR);
    assert.match(actual.repair?.skipped[0].reason, /--sync/);
    assert.equal(actual.verification?.recovered, false);
    assert.equal(countCalls(calls, 'sleep'), 0);
  });

  it('gives up after the verify timeout when the connector never re-attaches', async () => {
    const { run, calls } = buildWorld({ recoverOnRestart: false });

    const actual = await run({ repair: true });

    assert.equal(actual.verification?.recovered, false);
    assert.deepEqual(actual.verification?.pending, [SOURCE]);
    assert.equal(actual.exitCode, DOCTOR_EXIT_CODE.UNHEALTHY);
    assert.ok(countCalls(calls, 'sleep') >= 1);
  });

  it('describes the internal topics once for the audit and once for the verification', async () => {
    const { run, calls } = buildWorld({ sinkStatus: failedStatus() });

    await run({ repair: true });

    assert.equal(countCalls(calls, 'describe'), 2);
  });
});

describe('resolveDbSsl', () => {
  const aws = { isAws: true };
  const local = { isAws: false };

  it('disables SSL locally unless asked for', () => {
    assert.equal(resolveDbSsl(local, {}), false);
    assert.deepEqual(resolveDbSsl(local, { DB_SSL: 'true' }), { rejectUnauthorized: false });
  });

  it('enables SSL on AWS and verifies the certificate only when DB_SSL_REJECT_UNAUTHORIZED=true', () => {
    assert.deepEqual(resolveDbSsl(aws, {}), { rejectUnauthorized: false });
    assert.deepEqual(resolveDbSsl(aws, { DB_SSL_REJECT_UNAUTHORIZED: 'true' }), { rejectUnauthorized: true });
  });

  it('lets an explicit opt-out win on AWS', () => {
    assert.equal(resolveDbSsl(aws, { DB_SSL: 'false' }), false);
    assert.equal(resolveDbSsl(aws, { DB_CONNECTION_WITH_NO_SSL: 'true' }), false);
  });
});
