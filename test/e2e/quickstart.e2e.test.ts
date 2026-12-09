/**
 * End-to-end: drives the BUILT CLI (dist/cli/bin.js) against a real PostgreSQL + Kafka + Kafka Connect
 * (Debezium source, Confluent JDBC sink) started with `npm run e2e:up`.
 *
 * Each run uses its own PROJECT_NAME, so connector, slot, publication and topic names never collide
 * with an earlier run; the replication slot is dropped at the end.
 */
import { spawnSync } from 'node:child_process';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import pg from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const ROOT = resolve(import.meta.dirname, '../..');
const BIN = join(ROOT, 'dist', 'cli', 'bin.js');
const PROJECT = `e2e${Date.now().toString(36)}`;
const CONNECT_URL = process.env.KCT_E2E_CONNECT_URL ?? 'http://localhost:28083';
const PG_PORT = Number(process.env.KCT_E2E_POSTGRES_PORT ?? 25432);
const SOURCE = `${PROJECT}-source-orders_service-all-events`;
const SINK = `${PROJECT}-sink-customers-from-orders_service-to-billing_service`;
const ANALYTICS_SINK = `${PROJECT}-sink-customers-from-orders_service-to-analytics_service`;
const FOREIGN = `foreign-${PROJECT}`;

const ENV: NodeJS.ProcessEnv = {
  PATH: process.env.PATH,
  SystemRoot: process.env.SystemRoot,
  PROJECT_NAME: PROJECT,
  KAFKA_CONNECT_URL: CONNECT_URL,
  KAFKA_URL: 'kafka:29092',
  DB_HOST: 'postgres',
  DB_PORT: '5432',
  DB_USERNAME: 'postgres',
  DB_PASSWORD: 'postgres',
  CPU_OPTIMIZED: 'true',
  CLI_DB_HOST: 'localhost',
  CLI_DB_PORT: String(PG_PORT),
  CLI_KAFKA_URL: process.env.KCT_E2E_KAFKA_URL ?? 'localhost:29192',
  KCT_LOG_FORMAT: 'json',
};

let configDir = '';

interface CliResult {
  code: number;
  out: string;
}

const kct = (...args: string[]): CliResult => {
  const result = spawnSync(process.execPath, [BIN, ...args, '-c', join(configDir, 'config.yaml')], {
    cwd: configDir,
    env: ENV,
    encoding: 'utf8',
    timeout: 180_000,
  });
  return { code: result.status ?? -1, out: `${result.stdout}${result.stderr}` };
};

const query = async <T extends Record<string, unknown>>(database: string, sql: string, values: unknown[] = []) => {
  const client = new pg.Client({ host: 'localhost', port: PG_PORT, user: 'postgres', password: 'postgres', database });
  await client.connect();
  try {
    return (await client.query<T>(sql, values)).rows;
  } finally {
    await client.end();
  }
};

const connect = async <T>(path: string, init?: RequestInit): Promise<{ status: number; body: T }> => {
  const response = await fetch(`${CONNECT_URL}${path}`, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...(init?.headers ?? {}) },
  });
  const text = await response.text();
  return { status: response.status, body: (text ? JSON.parse(text) : null) as T };
};

const connectorState = async (name: string): Promise<string | undefined> =>
  (await connect<{ connector?: { state: string } }>(`/connectors/${name}/status`)).body?.connector?.state;

/** Polls until `check` returns true or the timeout expires. */
const eventually = async (check: () => Promise<boolean>, timeoutMs = 90_000, label = 'condition'): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check().catch(() => false)) return;
    await new Promise((r) => setTimeout(r, 1_000));
  }
  throw new Error(`Timed out waiting for ${label}`);
};

const replica = (database: string) =>
  query<{ id: number; name: string; status: string }>(database, 'SELECT id, name, status FROM customers ORDER BY id');

/** The JSON summary line the CLI logs at the end of sync / plan. */
const summaryOf = (out: string): Record<string, unknown> => {
  const line = out
    .split('\n')
    .map((l) => l.trim())
    .filter((l) => l.startsWith('{'))
    .map((l) => JSON.parse(l) as { msg?: string; summary?: Record<string, unknown> })
    .find((entry) => entry.msg === 'Summary');
  if (!line?.summary) throw new Error(`No summary in output:\n${out}`);
  return line.summary;
};

beforeAll(async () => {
  const health = await fetch(`${CONNECT_URL}/connector-plugins`).catch(() => null);
  if (!health?.ok) {
    throw new Error(`Kafka Connect is not reachable at ${CONNECT_URL} — run \`npm run e2e:up\` first`);
  }
  configDir = mkdtempSync(join(tmpdir(), 'kct-e2e-'));
  cpSync(join(ROOT, 'examples', 'quickstart'), configDir, { recursive: true });
  await query('orders', 'DELETE FROM orders');
  await query('orders', 'DELETE FROM customers');
  await query(
    'orders',
    `INSERT INTO customers (id, name, email) VALUES (1, 'Ada', 'ada@example.com'), (2, 'Grace', 'grace@example.com')`,
  );
  await query('billing', 'DELETE FROM customers');
  await query('analytics', 'DELETE FROM customers');
});

afterAll(async () => {
  for (const name of [SOURCE, SINK, ANALYTICS_SINK, FOREIGN]) {
    await connect(`/connectors/${name}`, { method: 'DELETE' }).catch(() => undefined);
  }
  await eventually(
    async () =>
      (await query('orders', `SELECT 1 FROM pg_replication_slots WHERE slot_name LIKE $1 AND active`, [`%${PROJECT}%`]))
        .length === 0,
    60_000,
    'slot release',
  ).catch(() => undefined);
  await query(
    'orders',
    `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE $1 AND NOT active`,
    [`%${PROJECT}%`],
  ).catch(() => undefined);
  if (configDir) rmSync(configDir, { recursive: true, force: true });
});

describe('quickstart end to end', () => {
  it('prepare creates the heartbeat and signal tables, idempotently', async () => {
    expect(kct('prepare').code).toBe(0);
    expect(kct('prepare').code).toBe(0);

    const tables = await query<{ table_name: string }>(
      'orders',
      `SELECT table_name FROM information_schema.tables WHERE table_name IN ('debezium_heartbeat', 'debezium_signal_orders_service') ORDER BY 1`,
    );
    expect(tables.map((t) => t.table_name)).toEqual(['debezium_heartbeat', 'debezium_signal_orders_service']);
  });

  it('render prints the connectors with secrets masked, without contacting Connect', () => {
    const outputFile = join(configDir, 'rendered.json');
    expect(kct('render', '-o', outputFile).code).toBe(0);

    const rendered = JSON.parse(readFileSync(outputFile, 'utf8')) as Array<{
      name: string;
      config: Record<string, string>;
    }>;
    expect(rendered.map((c) => c.name)).toEqual([SOURCE, SINK]);
    const source = rendered[0].config;
    expect(source['database.password']).toBe('****');
    expect(source['column.exclude.list']).toBe('public.customers.email');
    expect(source['table.include.list']).toBe(
      'public.customers,public.orders,public.debezium_heartbeat,public.debezium_signal_orders_service',
    );
    expect(rendered[1].config.topics).toBe(`dbz.${PROJECT}.public.customers`);
  });

  it('plan reports the pending creations and exits 1', () => {
    const result = kct('plan');
    expect(result.code).toBe(1);
    expect(summaryOf(result.out)).toMatchObject({ created: 2, updated: 0, removed: 0 });
  });

  it('sync creates both connectors and the sink replicates the initial snapshot', async () => {
    const result = kct('sync');
    expect(result.code).toBe(0);
    expect(summaryOf(result.out)).toMatchObject({ created: 2, failed: 0 });
    expect(await connectorState(SOURCE)).toBe('RUNNING');
    expect(await connectorState(SINK)).toBe('RUNNING');

    await eventually(async () => (await replica('billing')).length === 2, 120_000, 'initial snapshot in billing');
    expect(await replica('billing')).toEqual([
      { id: 1, name: 'Ada', status: 'active' },
      { id: 2, name: 'Grace', status: 'active' },
    ]);
  });

  it('streams inserts, updates and deletes to the replica', async () => {
    await query('orders', `INSERT INTO customers (id, name) VALUES (3, 'Linus')`);
    await query('orders', `UPDATE customers SET name = 'Ada Lovelace', status = 'vip' WHERE id = 1`);
    await query('orders', `DELETE FROM customers WHERE id = 2`);

    const expected = [
      { id: 1, name: 'Ada Lovelace', status: 'vip' },
      { id: 3, name: 'Linus', status: 'active' },
    ];
    await eventually(
      async () => JSON.stringify(await replica('billing')) === JSON.stringify(expected),
      90_000,
      'CDC changes',
    );
  });

  it('a second sync is a no-op and plan exits 0 once converged', () => {
    const sync = kct('sync');
    expect(sync.code).toBe(0);
    expect(summaryOf(sync.out)).toMatchObject({ unchanged: 2, created: 0, updated: 0, removed: 0 });
    expect(kct('plan').code).toBe(0);
  });

  it('a sink added to a running source gets an ad-hoc snapshot through the signal table', async () => {
    writeFileSync(join(configDir, 'services', 'analytics.yaml'), 'analytics_service:\n  db_name: analytics\n');
    const ordersFile = join(configDir, 'services', 'orders.yaml');
    writeFileSync(
      ordersFile,
      `${readFileSync(ordersFile, 'utf8')}    customers_to_analytics:\n      source_table: customers\n      target_database: analytics_service\n      columns:\n        - id\n        - name\n        - status\n`,
    );

    const result = kct('sync');
    expect(result.code).toBe(0);
    expect(summaryOf(result.out)).toMatchObject({ created: 1, unchanged: 2, snapshots: { triggered: 1, skipped: 0 } });

    await eventually(async () => (await replica('analytics')).length === 2, 120_000, 'ad-hoc snapshot in analytics');
    expect((await replica('analytics')).map((row) => row.id)).toEqual([1, 3]);
  });

  it('stop pauses and resume restarts every connector', async () => {
    expect(kct('stop').code).toBe(0);
    await eventually(async () => (await connectorState(SOURCE)) === 'PAUSED', 30_000, 'PAUSED');

    expect(kct('resume').code).toBe(0);
    expect(await connectorState(SOURCE)).toBe('RUNNING');
    expect(await connectorState(SINK)).toBe('RUNNING');
  });

  it('status lists the connectors', () => {
    const result = kct('status');
    expect(result.code).toBe(0);
    expect(result.out).toContain(SOURCE);
  });

  it('doctor reports a healthy CDC pipeline', () => {
    const result = kct('doctor');
    expect(result.out).not.toContain('UNHEALTHY');
    expect(result.code).toBe(0);
  });

  it('sync keeps connectors it does not manage unless --prune all', async () => {
    const created = await connect(`/connectors`, {
      method: 'POST',
      body: JSON.stringify({
        name: FOREIGN,
        config: {
          'connector.class': 'org.apache.kafka.connect.mirror.MirrorHeartbeatConnector',
          'source.cluster.alias': 'a',
          'target.cluster.alias': 'b',
          'tasks.max': '1',
        },
        initial_state: 'PAUSED',
      }),
    });
    expect(created.status).toBe(201);

    expect(kct('plan').code).toBe(0);
    const prunePlan = kct('plan', '--prune', 'all');
    expect(prunePlan.code).toBe(1);
    expect(summaryOf(prunePlan.out)).toMatchObject({ removed: 1 });
    expect((await connect(`/connectors/${FOREIGN}`)).status).toBe(200);
  });
});
