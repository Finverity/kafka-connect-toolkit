import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { PrepareOperation, buildPrepareStatements, type PrepareDatabaseClient } from '../prepare-operation.js';
import { logger } from '../../logger/logger.js';
import type { ServiceConfig } from '../../types.js';
import { isolateEnv } from '../../../test/helpers/env.js';
import { fakeConnectorService, operationContext } from '../../../test/helpers/fakes.js';

logger.level = 'silent';

const fakeClient = (walLevel: string | null = 'logical') => {
  const client = {
    connect: vi.fn(async () => undefined),
    query: vi.fn(async (sql: string) =>
      sql === 'SHOW wal_level' ? { rows: walLevel ? [{ wal_level: walLevel }] : [] } : { rows: [] },
    ),
    end: vi.fn(async () => undefined),
  };
  return client satisfies PrepareDatabaseClient;
};

const inputConnectors: Record<string, ServiceConfig> = {
  orders_service: {
    db_name: 'orders_db',
    connector_name: 'orders-connector',
    db_host: 'pg',
    db_port: '6543',
    db_user: 'debezium',
    db_password: 'pw',
  },
  billing_service: { db_name: 'billing_db' },
};

describe('PrepareOperation', () => {
  let restoreEnv: () => void;

  beforeEach(() => {
    restoreEnv = isolateEnv();
    delete process.env.CLI_DB_HOST;
    delete process.env.CLI_DB_PORT;
  });

  afterEach(() => {
    restoreEnv();
    vi.restoreAllMocks();
  });

  const prepare = async (client: PrepareDatabaseClient, databases = {}) => {
    const mockFactory = vi.fn(() => client);
    const { connectorService } = fakeConnectorService();
    const actual = await new PrepareOperation(mockFactory).execute(
      operationContext(connectorService, {
        config: { connectors: inputConnectors },
        credentials: { application: { project_name: 'shop' }, databases },
        args: { operation: 'prepare' },
      }),
    );
    return { actual, mockFactory };
  };

  it('creates the heartbeat and signal tables of every captured database only', async () => {
    const mockClient = fakeClient();

    const { actual, mockFactory } = await prepare(mockClient);

    expect(actual).toEqual({
      operation: 'prepare',
      results: { orders_service: { action: 'prepared' } },
      failed: 0,
      exitCode: 0,
      environment: 'test',
    });
    expect(mockFactory).toHaveBeenCalledWith({
      host: 'pg',
      port: 6543,
      database: 'orders_db',
      user: 'debezium',
      password: 'pw',
    });
    expect(mockClient.query.mock.calls.map(([sql]) => sql)).toEqual([
      'SHOW wal_level',
      ...buildPrepareStatements('public', 'orders_service'),
    ]);
    expect(mockClient.end).toHaveBeenCalled();
  });

  it('connects to the physical database and schema named by the credentials, with SSL and CLI overrides', async () => {
    process.env.DB_SSL = 'true';
    process.env.CLI_DB_HOST = 'localhost';
    process.env.CLI_DB_PORT = 'not-a-port';
    const mockClient = fakeClient();

    const { mockFactory } = await prepare(mockClient, {
      orders_db: { db_name: 'orders_physical', db_schema: 'sales' },
    });

    expect(mockFactory).toHaveBeenCalledWith(
      expect.objectContaining({
        host: 'localhost',
        port: 5432,
        database: 'orders_physical',
        ssl: { rejectUnauthorized: false },
      }),
    );
    expect(mockClient.query).toHaveBeenCalledWith(expect.stringContaining('sales.debezium_heartbeat'));
  });

  it('warns when wal_level is not logical but still prepares', async () => {
    const mockWarn = vi.spyOn(logger, 'warn');

    const { actual } = await prepare(fakeClient('replica'));

    expect(actual.exitCode).toBe(0);
    expect(mockWarn).toHaveBeenCalledWith(expect.stringContaining('wal_level is "replica"'));
  });

  it('warns when wal_level cannot be read', async () => {
    const mockWarn = vi.spyOn(logger, 'warn');

    await prepare(fakeClient(null));

    expect(mockWarn).toHaveBeenCalledWith(expect.stringContaining('wal_level is "undefined"'));
  });

  it('reports a failing database with exit code 1 and still closes the connection', async () => {
    const mockClient = fakeClient();
    mockClient.query.mockRejectedValueOnce(new Error('permission denied'));

    const { actual } = await prepare(mockClient);

    expect(actual).toMatchObject({
      results: { orders_service: { action: 'failed', error: 'permission denied' } },
      failed: 1,
      exitCode: 1,
    });
    expect(mockClient.end).toHaveBeenCalled();
  });

  it('reports a connection failure', async () => {
    const mockClient = fakeClient();
    mockClient.connect.mockRejectedValue(new Error('ECONNREFUSED'));

    const { actual } = await prepare(mockClient);

    expect(actual.exitCode).toBe(1);
    expect(mockClient.query).not.toHaveBeenCalled();
  });

  it('builds a real pg client by default', async () => {
    const { connectorService } = fakeConnectorService();
    const inputConfig = {
      connectors: { a_service: { db_name: 'a', connector_name: 'a', db_host: '127.0.0.1', db_port: '1' } },
    };

    const actual = await new PrepareOperation().execute(operationContext(connectorService, { config: inputConfig }));

    expect(actual.exitCode).toBe(1);
  });
});

describe('buildPrepareStatements', () => {
  it('builds idempotent statements for the schema and service', () => {
    const actual = buildPrepareStatements('sales', 'orders_service');

    expect(actual).toEqual([
      'CREATE TABLE IF NOT EXISTS sales.debezium_heartbeat (id SERIAL PRIMARY KEY, last_heartbeat TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now())',
      'INSERT INTO sales.debezium_heartbeat (id, last_heartbeat) VALUES (1, now()) ON CONFLICT (id) DO NOTHING',
      'CREATE TABLE IF NOT EXISTS sales.debezium_signal_orders_service (id VARCHAR(42) PRIMARY KEY, type VARCHAR(32) NOT NULL, data TEXT NULL)',
    ]);
  });

  it.each([
    ['sales; DROP TABLE x', 'orders_service', 'Invalid schema name: sales; DROP TABLE x'],
    ['1sales', 'orders_service', 'Invalid schema name: 1sales'],
    ['sales', 'orders-service', 'Invalid signal table name: debezium_signal_orders-service'],
  ])('rejects identifiers that are not plain SQL names (%s, %s)', (inputSchema, inputService, expectedMessage) => {
    expect(() => buildPrepareStatements(inputSchema, inputService)).toThrow(expectedMessage);
  });
});
