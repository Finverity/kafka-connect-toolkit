import { describe, it } from 'vitest';
import assert from 'node:assert/strict';
import { logger } from '../../logger/logger.js';

logger.level = 'silent';

import { SlotInspector, type DoctorSsl, type InspectorClient, type QueryResultLike } from '../slot-inspector.js';
import { PG_ERROR_CODE } from '../doctor.consts.js';

const dbConfig = { host: 'db', port: 5432, database: 'workflow_service', user: 'master', password: 'secret' };

const pgError = (code: string, message: string = code): Error & { code: string } =>
  Object.assign(new Error(message), { code });

/**
 * Scripted pg client: `handlers` is an ordered list of [substring, response|Error];
 * the first handler whose substring appears in the SQL answers the query.
 */
type Handler = [string, QueryResultLike | Error];

interface FakeClient extends InspectorClient {
  queries: Array<{ sql: string; params?: unknown[] }>;
  ended: boolean;
}

const buildFakeClient = (handlers: Handler[], { connectError }: { connectError?: Error } = {}): FakeClient => {
  const client: FakeClient = {
    queries: [],
    ended: false,
    async connect() {
      if (connectError) throw connectError;
    },
    async end() {
      client.ended = true;
    },
    async query(sql, params) {
      client.queries.push({ sql, params });
      const handler = handlers.find(([needle]) => sql.includes(needle));
      if (!handler) throw new Error(`unexpected query: ${sql}`);
      const response = handler[1];
      if (response instanceof Error) throw response;
      return response;
    },
  };
  return client;
};

const slotRow = {
  slot_name: 's',
  active: false,
  wal_status: 'lost',
  restart_lsn: null,
  confirmed_flush_lsn: '1/1',
  lag_bytes: 42,
};

describe('SlotInspector.inspect', () => {
  it('returns the slot row, heartbeat age and max_slot_wal_keep_size', async () => {
    const client = buildFakeClient([
      ['FROM pg_replication_slots', { rows: [slotRow] }],
      [
        'debezium_heartbeat',
        { rows: [{ last_heartbeat: '2026-09-04T18:36:25Z', minutes_since_heartbeat: '4696.4567' }] },
      ],
      ['max_slot_wal_keep_size', { rows: [{ setting: '5000' }] }],
    ]);
    const inspector = new SlotInspector({ ssl: false, clientFactory: () => client });

    const actual = await inspector.inspect(dbConfig, { slotName: 's', schema: 'public' });

    assert.deepEqual(actual.slot, slotRow);
    assert.equal(actual.heartbeat.exists, true);
    assert.equal(actual.heartbeat.minutesSinceHeartbeat, 4696.46);
    assert.equal(actual.maxSlotWalKeepSize, '5000');
    assert.equal(client.ended, true);
  });

  it('falls back to the legacy query when wal_status does not exist (Postgres < 13)', async () => {
    const client = buildFakeClient([
      ['\n         wal_status,', pgError(PG_ERROR_CODE.UNDEFINED_COLUMN)],
      ['NULL::text', { rows: [{ ...slotRow, wal_status: null }] }],
      ['debezium_heartbeat', { rows: [] }],
      ['max_slot_wal_keep_size', { rows: [] }],
    ]);
    const inspector = new SlotInspector({ ssl: false, clientFactory: () => client });

    const actual = await inspector.inspect(dbConfig, { slotName: 's', schema: 'public' });

    assert.equal(actual.slot?.wal_status, null);
    assert.equal(actual.heartbeat.exists, true);
    assert.equal(actual.heartbeat.minutesSinceHeartbeat, null);
    assert.equal(actual.maxSlotWalKeepSize, null);
  });

  it('reports a missing heartbeat table instead of failing the inspection', async () => {
    const client = buildFakeClient([
      ['FROM pg_replication_slots', { rows: [] }],
      [
        'debezium_heartbeat',
        pgError(PG_ERROR_CODE.UNDEFINED_TABLE, 'relation "public.debezium_heartbeat" does not exist'),
      ],
      ['max_slot_wal_keep_size', { rows: [] }],
    ]);
    const inspector = new SlotInspector({ ssl: false, clientFactory: () => client });

    const actual = await inspector.inspect(dbConfig, { slotName: 's', schema: 'public' });

    assert.equal(actual.slot, null);
    assert.deepEqual(actual.heartbeat, { exists: false, lastHeartbeat: null, minutesSinceHeartbeat: null });
  });

  it('rejects a schema name that is not a plain identifier', async () => {
    const client = buildFakeClient([['FROM pg_replication_slots', { rows: [] }]]);
    const inspector = new SlotInspector({ ssl: false, clientFactory: () => client });

    await assert.rejects(
      () => inspector.inspect(dbConfig, { slotName: 's', schema: 'public"; DROP TABLE x; --' }),
      /Invalid schema/,
    );
  });

  it('reconnects without SSL when the server does not support it', async () => {
    const attempts: DoctorSsl[] = [];
    const plainClient = buildFakeClient([
      ['FROM pg_replication_slots', { rows: [] }],
      ['debezium_heartbeat', { rows: [] }],
      ['max_slot_wal_keep_size', { rows: [] }],
    ]);
    const inspector = new SlotInspector({
      ssl: { rejectUnauthorized: false },
      clientFactory: (config) => {
        attempts.push(config.ssl);
        return config.ssl
          ? buildFakeClient([], { connectError: new Error('The server does not support SSL connections') })
          : plainClient;
      },
    });

    await inspector.inspect(dbConfig, { slotName: 's', schema: 'public' });

    assert.deepEqual(attempts, [{ rejectUnauthorized: false }, false]);
  });
});

describe('SlotInspector.dropSlot', () => {
  it('drops an inactive slot from its own database', async () => {
    const client = buildFakeClient([
      ['SELECT active FROM pg_replication_slots', { rows: [{ active: false }] }],
      ['pg_drop_replication_slot', { rows: [] }],
    ]);
    const inspector = new SlotInspector({ ssl: false, clientFactory: () => client });

    const actual = await inspector.dropSlot(dbConfig, 'dbz_slot_x');

    assert.deepEqual(actual, { slotName: 'dbz_slot_x', dropped: true });
    assert.deepEqual(client.queries[1].params, ['dbz_slot_x']);
  });

  it('refuses to drop an active slot', async () => {
    const client = buildFakeClient([['SELECT active FROM pg_replication_slots', { rows: [{ active: true }] }]]);
    const inspector = new SlotInspector({ ssl: false, clientFactory: () => client });

    await assert.rejects(() => inspector.dropSlot(dbConfig, 'dbz_slot_x'), /it is active/);
    assert.equal(client.queries.length, 1);
  });

  it('reports a slot that disappeared in the meantime without dropping anything', async () => {
    const client = buildFakeClient([['SELECT active FROM pg_replication_slots', { rows: [] }]]);
    const inspector = new SlotInspector({ ssl: false, clientFactory: () => client });

    const actual = await inspector.dropSlot(dbConfig, 'dbz_slot_x');

    assert.deepEqual(actual, { slotName: 'dbz_slot_x', dropped: false, reason: 'missing' });
  });
});
