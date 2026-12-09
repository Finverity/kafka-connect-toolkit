import { describe, it } from 'vitest';
import assert from 'node:assert/strict';
import { logger } from '../../logger/logger.js';

logger.level = 'silent';

import {
  classifySlot,
  diagnoseSourceService,
  diagnoseSinkConnector,
  diagnoseInternalTopics,
  summarizeDiagnoses,
  resolveExitCode,
} from '../diagnosis.js';
import {
  DOCTOR_ACTION,
  DOCTOR_EXIT_CODE,
  DOCTOR_ISSUE,
  SLOT_STATE,
  REQUIRED_CLEANUP_POLICY,
} from '../doctor.consts.js';
import type { DiagnosedItem, TopicsDiagnosis } from '../doctor.types.js';

/** A diagnosed item with its identity fields, as the auditor produces it. */
const item = (value: DiagnosedItem & Record<string, unknown>): DiagnosedItem => value;
const topicsOk = (): Pick<TopicsDiagnosis, 'healthy' | 'actions'> => ({ healthy: true, actions: [] });

const runningStatus = () => ({
  connector: { state: 'RUNNING' },
  tasks: [{ id: 0, state: 'RUNNING' }],
});

const failedTaskStatus = (trace = 'ConnectException: Unable to obtain valid replication slot') => ({
  connector: { state: 'RUNNING' },
  tasks: [{ id: 0, state: 'FAILED', trace }],
});

const freshHeartbeat = () => ({ exists: true, minutesSinceHeartbeat: 0.5 });
const staleHeartbeat = () => ({ exists: true, minutesSinceHeartbeat: 4696 });

describe('classifySlot', () => {
  it('reports a missing slot when the catalog row is absent', () => {
    assert.equal(classifySlot(null), SLOT_STATE.MISSING);
    assert.equal(classifySlot(undefined), SLOT_STATE.MISSING);
  });

  it('reports lost when Postgres invalidated the slot (wal_status=lost)', () => {
    const inputRow = { active: false, wal_status: 'lost', restart_lsn: null, confirmed_flush_lsn: '1194/BC0065C0' };
    assert.equal(classifySlot(inputRow), SLOT_STATE.LOST);
  });

  it('reports lost when restart_lsn is null even without wal_status (older Postgres)', () => {
    const inputRow = { active: false, restart_lsn: null, confirmed_flush_lsn: '1194/BC0065C0' };
    assert.equal(classifySlot(inputRow), SLOT_STATE.LOST);
  });

  it('reports active for an attached slot', () => {
    const inputRow = { active: true, wal_status: 'reserved', restart_lsn: '1/1', confirmed_flush_lsn: '1/2' };
    assert.equal(classifySlot(inputRow), SLOT_STATE.ACTIVE);
  });

  it('reports inactive for a valid but detached slot', () => {
    const inputRow = { active: false, wal_status: 'reserved', restart_lsn: '1/1', confirmed_flush_lsn: '1/2' };
    assert.equal(classifySlot(inputRow), SLOT_STATE.INACTIVE);
  });
});

describe('diagnoseSourceService', () => {
  const baseInput = {
    serviceName: 'workflow_service',
    connectorName: 'app-source-workflow_service-all-events',
    slotName: 'dbz_slot_app_workflow_service_all',
    heartbeatThresholdMinutes: 15,
  };

  it('is healthy when the slot is active, the task runs and the heartbeat is fresh', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.ACTIVE,
      heartbeat: freshHeartbeat(),
      connectorStatus: runningStatus(),
    });

    assert.equal(actual.healthy, true);
    assert.deepEqual(actual.issues, []);
    assert.deepEqual(actual.actions, []);
  });

  it('plans drop + restart for a lost slot', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.LOST,
      heartbeat: staleHeartbeat(),
      connectorStatus: failedTaskStatus(),
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.SLOT_LOST));
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.DROP_SLOT, DOCTOR_ACTION.RESTART_CONNECTOR]);
  });

  it('never drops a slot that is still active even if Postgres flags it lost', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.LOST,
      slotActive: true,
      heartbeat: staleHeartbeat(),
      connectorStatus: runningStatus(),
    });

    assert.equal(actual.healthy, false);
    assert.ok(!actual.actions.includes(DOCTOR_ACTION.DROP_SLOT));
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.SLOT_LOST_BUT_ACTIVE));
  });

  it('restarts the connector when the slot is missing and the task failed', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.MISSING,
      heartbeat: staleHeartbeat(),
      connectorStatus: failedTaskStatus(),
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.SLOT_MISSING));
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.RESTART_CONNECTOR]);
  });

  it('treats a missing slot with a running task and fresh heartbeat as still starting (no action)', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.MISSING,
      heartbeat: freshHeartbeat(),
      connectorStatus: runningStatus(),
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.SLOT_MISSING));
    assert.deepEqual(actual.actions, []);
  });

  it('restarts a running connector whose slot is inactive and heartbeat stale (stuck task)', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.INACTIVE,
      heartbeat: staleHeartbeat(),
      connectorStatus: runningStatus(),
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.SLOT_INACTIVE));
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.HEARTBEAT_STALE));
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.RESTART_CONNECTOR]);
  });

  it('reports an inactive slot with a fresh heartbeat as a transient (deploy teardown) without action', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.INACTIVE,
      heartbeat: freshHeartbeat(),
      connectorStatus: runningStatus(),
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.SLOT_INACTIVE));
    assert.deepEqual(actual.actions, []);
  });

  it('restarts failed tasks even when the slot itself looks active', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.ACTIVE,
      heartbeat: freshHeartbeat(),
      connectorStatus: failedTaskStatus('java.lang.OutOfMemoryError'),
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.TASK_FAILED));
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.RESTART_CONNECTOR]);
  });

  it('resumes a paused connector', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.INACTIVE,
      heartbeat: staleHeartbeat(),
      connectorStatus: { connector: { state: 'PAUSED' }, tasks: [{ id: 0, state: 'PAUSED' }] },
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.CONNECTOR_PAUSED));
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.RESUME_CONNECTOR]);
  });

  it('still plans a slot drop for a paused connector sitting on a lost slot', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.LOST,
      heartbeat: staleHeartbeat(),
      connectorStatus: { connector: { state: 'PAUSED' }, tasks: [{ id: 0, state: 'PAUSED' }] },
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.CONNECTOR_PAUSED));
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.SLOT_LOST));
    // Resume (not restart) is the recovery action for a paused connector.
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.RESUME_CONNECTOR, DOCTOR_ACTION.DROP_SLOT]);
  });

  it('flags an unregistered connector as needing sync instead of restarting it', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.MISSING,
      heartbeat: { exists: false, minutesSinceHeartbeat: null },
      connectorStatus: null,
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.CONNECTOR_MISSING));
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.SYNC_CONNECTOR]);
  });

  it('flags a missing heartbeat table without inventing a restart', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.ACTIVE,
      heartbeat: { exists: false, minutesSinceHeartbeat: null },
      connectorStatus: runningStatus(),
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.HEARTBEAT_TABLE_MISSING));
    assert.deepEqual(actual.actions, []);
  });

  it('reports a stale heartbeat on an active slot without restarting (could be a long snapshot)', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.ACTIVE,
      heartbeat: staleHeartbeat(),
      connectorStatus: runningStatus(),
    });

    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.HEARTBEAT_STALE));
    assert.deepEqual(actual.actions, []);
  });

  it('restarts an active slot only when staleness exceeds the opt-in staleActiveRestartMinutes', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.ACTIVE,
      heartbeat: staleHeartbeat(),
      connectorStatus: runningStatus(),
      staleActiveRestartMinutes: 60,
    });

    assert.deepEqual(actual.actions, [DOCTOR_ACTION.RESTART_CONNECTOR]);
  });

  it('keeps an active slot alone when staleness is under the opt-in threshold', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.ACTIVE,
      heartbeat: staleHeartbeat(),
      connectorStatus: runningStatus(),
      staleActiveRestartMinutes: 6000,
    });

    assert.deepEqual(actual.actions, []);
  });

  it('plans resume + drop (no restart) for a paused connector sitting on a lost slot', () => {
    const actual = diagnoseSourceService({
      ...baseInput,
      slotState: SLOT_STATE.LOST,
      heartbeat: staleHeartbeat(),
      connectorStatus: { connector: { state: 'PAUSED' }, tasks: [{ id: 0, state: 'PAUSED' }] },
    });

    assert.ok(actual.issues.includes(DOCTOR_ISSUE.CONNECTOR_PAUSED));
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.SLOT_LOST));
    // Resume (not restart) is the recovery action for a paused connector.
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.RESUME_CONNECTOR, DOCTOR_ACTION.DROP_SLOT]);
    assert.ok(!actual.issues.includes(DOCTOR_ISSUE.HEARTBEAT_STALE));
  });
});

describe('diagnoseSinkConnector', () => {
  it('is healthy when connector and tasks run', () => {
    const actual = diagnoseSinkConnector({ connectorName: 'app-sink-deals', connectorStatus: runningStatus() });
    assert.equal(actual.healthy, true);
    assert.deepEqual(actual.actions, []);
  });

  it('restarts failed sink tasks', () => {
    const actual = diagnoseSinkConnector({
      connectorName: 'app-sink-deals',
      connectorStatus: failedTaskStatus('SQLException: connection refused'),
    });
    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.TASK_FAILED));
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.RESTART_CONNECTOR]);
  });

  it('resumes a paused sink connector', () => {
    const actual = diagnoseSinkConnector({
      connectorName: 'app-sink-deals',
      connectorStatus: { connector: { state: 'PAUSED' }, tasks: [] },
    });
    assert.deepEqual(actual.actions, [DOCTOR_ACTION.RESUME_CONNECTOR]);
  });
});

describe('diagnoseInternalTopics', () => {
  it('is healthy when every internal topic is compact', () => {
    const actual = diagnoseInternalTopics([
      { topic: 'connect-configs', exists: true, cleanupPolicy: 'compact' },
      { topic: 'connect-offsets', exists: true, cleanupPolicy: 'compact' },
      { topic: 'connect-status', exists: true, cleanupPolicy: 'compact' },
    ]);
    assert.equal(actual.healthy, true);
    assert.deepEqual(actual.actions, []);
  });

  it('plans a compact re-assert for a drifted topic (the boot-loop trigger)', () => {
    const actual = diagnoseInternalTopics([
      { topic: 'connect-configs', exists: true, cleanupPolicy: 'compact' },
      { topic: 'connect-offsets', exists: true, cleanupPolicy: 'delete' },
      { topic: 'connect-status', exists: true, cleanupPolicy: 'delete' },
    ]);
    assert.equal(actual.healthy, false);
    assert.deepEqual(actual.actions, [
      { action: DOCTOR_ACTION.COMPACT_TOPIC, topic: 'connect-offsets', policy: REQUIRED_CLEANUP_POLICY },
      { action: DOCTOR_ACTION.COMPACT_TOPIC, topic: 'connect-status', policy: REQUIRED_CLEANUP_POLICY },
    ]);
  });

  it('warns about a missing topic without trying to alter it', () => {
    const actual = diagnoseInternalTopics([{ topic: 'connect-offsets', exists: false, cleanupPolicy: null }]);
    assert.equal(actual.healthy, false);
    assert.ok(actual.issues.includes(DOCTOR_ISSUE.TOPIC_MISSING));
    assert.deepEqual(actual.actions, []);
  });

  it('stays neutral when the check could not run (no broker access)', () => {
    const actual = diagnoseInternalTopics(null);
    assert.equal(actual.healthy, true);
    assert.equal(actual.skipped, true);
  });
});

describe('summarizeDiagnoses', () => {
  it('rolls up health and counts across sources, sinks and topics', () => {
    const actual = summarizeDiagnoses({
      sources: [
        item({ serviceName: 'a', healthy: true, issues: [], actions: [] }),
        item({
          serviceName: 'b',
          healthy: false,
          issues: [DOCTOR_ISSUE.SLOT_LOST],
          actions: [DOCTOR_ACTION.DROP_SLOT],
        }),
      ],
      sinks: [
        item({
          connectorName: 's',
          healthy: false,
          issues: [DOCTOR_ISSUE.TASK_FAILED],
          actions: [DOCTOR_ACTION.RESTART_CONNECTOR],
        }),
      ],
      topics: topicsOk(),
    });

    assert.equal(actual.healthy, false);
    assert.equal(actual.unhealthySources, 1);
    assert.equal(actual.unhealthySinks, 1);
    assert.equal(actual.plannedActions, 2);
  });

  it('is healthy only when everything is healthy', () => {
    const actual = summarizeDiagnoses({
      sources: [item({ serviceName: 'a', healthy: true, issues: [], actions: [] })],
      sinks: [],
      topics: topicsOk(),
    });
    assert.equal(actual.healthy, true);
    assert.equal(actual.plannedActions, 0);
  });
});

describe('resolveExitCode', () => {
  const transientOnly = () =>
    summarizeDiagnoses({
      sources: [item({ serviceName: 'a', healthy: false, issues: [DOCTOR_ISSUE.SLOT_INACTIVE], actions: [] })],
      sinks: [],
      topics: topicsOk(),
    });

  it('exits 0 for a transient-only verdict (deploy teardown) by default', () => {
    const summary = transientOnly();
    assert.equal(summary.healthy, false);
    assert.equal(summary.transientOnly, true);
    assert.equal(resolveExitCode(summary, { strict: false }), DOCTOR_EXIT_CODE.HEALTHY);
  });

  it('exits 2 for a transient-only verdict in strict mode', () => {
    assert.equal(resolveExitCode(transientOnly(), { strict: true }), DOCTOR_EXIT_CODE.UNHEALTHY);
  });

  it('exits 2 when any repair action is planned', () => {
    const summary = summarizeDiagnoses({
      sources: [
        item({
          serviceName: 'a',
          healthy: false,
          issues: [DOCTOR_ISSUE.SLOT_LOST],
          actions: [DOCTOR_ACTION.DROP_SLOT],
        }),
      ],
      sinks: [],
      topics: topicsOk(),
    });
    assert.equal(resolveExitCode(summary, { strict: false }), DOCTOR_EXIT_CODE.UNHEALTHY);
  });

  it('exits 2 for a non-transient issue even without an action (stale heartbeat on an active slot)', () => {
    const summary = summarizeDiagnoses({
      sources: [item({ serviceName: 'a', healthy: false, issues: [DOCTOR_ISSUE.HEARTBEAT_STALE], actions: [] })],
      sinks: [],
      topics: topicsOk(),
    });
    assert.equal(summary.transientOnly, false);
    assert.equal(resolveExitCode(summary, { strict: false }), DOCTOR_EXIT_CODE.UNHEALTHY);
  });

  it('exits 0 when everything is healthy', () => {
    const summary = summarizeDiagnoses({ sources: [], sinks: [], topics: topicsOk() });
    assert.equal(resolveExitCode(summary, { strict: true }), DOCTOR_EXIT_CODE.HEALTHY);
  });
});
