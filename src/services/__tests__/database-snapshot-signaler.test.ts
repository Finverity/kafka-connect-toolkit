import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { DatabaseSnapshotSignaler } from '../database-snapshot-signaler.js';
import { logger } from '../../logger/logger.js';
import { isolateEnv } from '../../../test/helpers/env.js';

logger.level = 'silent';

const mockSourceConnector = {
  config: {
    'database.hostname': 'orders-host',
    'database.port': '6432',
    'database.dbname': 'orders_db',
    'database.user': 'replicator',
    'database.password': 'pw',
  },
};

const fakeClient = (queryError?: Error) => ({
  connect: vi.fn().mockResolvedValue(undefined),
  query: vi.fn().mockImplementation(async () => {
    if (queryError) throw queryError;
  }),
  end: vi.fn().mockResolvedValue(undefined),
});

describe('DatabaseSnapshotSignaler', () => {
  let restoreEnv: () => void;

  beforeEach(() => {
    restoreEnv = isolateEnv();
  });

  afterEach(() => restoreEnv());

  describe('sendSnapshotSignal', () => {
    it('inserts an execute-snapshot row through the source connector credentials and closes the connection', async () => {
      const mockClient = fakeClient();
      const mockFactory = vi.fn().mockReturnValue(mockClient);
      const signaler = new DatabaseSnapshotSignaler(mockFactory);

      const actual = await signaler.sendSnapshotSignal('orders_service', ['orders'], mockSourceConnector, 'sales');

      expect(actual).toMatch(/^[0-9a-f-]{36}$/);
      expect(mockFactory).toHaveBeenCalledWith({
        host: 'orders-host',
        port: 6432,
        database: 'orders_db',
        user: 'replicator',
        password: 'pw',
      });
      expect(mockClient.query).toHaveBeenCalledWith({
        text: 'INSERT INTO sales.debezium_signal_orders_service (id, type, data) VALUES ($1, $2, $3);',
        values: [actual, 'execute-snapshot', '{"data-collections":["sales.orders"]}'],
      });
      expect(mockClient.end).toHaveBeenCalled();
    });

    it('closes the connection and rethrows when the insert fails', async () => {
      const mockClient = fakeClient(new Error('relation does not exist'));
      const signaler = new DatabaseSnapshotSignaler(() => mockClient);

      await expect(signaler.sendSnapshotSignal('orders_service', ['orders'], mockSourceConnector)).rejects.toThrow(
        'relation does not exist',
      );
      expect(mockClient.end).toHaveBeenCalled();
    });

    it('refuses to signal without the source connector configuration', async () => {
      const signaler = new DatabaseSnapshotSignaler(() => fakeClient());

      await expect(signaler.sendSnapshotSignal('orders_service', ['orders'], null)).rejects.toThrow(
        'No database configuration found for service: orders_service',
      );
    });
  });

  describe('getDatabaseConfigFromSource', () => {
    const signaler = new DatabaseSnapshotSignaler();

    it('defaults the port to 5432', () => {
      const actual = signaler.getDatabaseConfigFromSource({
        config: { ...mockSourceConnector.config, 'database.port': 'x' },
      });

      expect(actual?.port).toBe(5432);
    });

    it.each([
      ['DB_SSL', 'true'],
      ['DB_CONNECTION_WITH_NO_SSL', 'false'],
    ])('connects over TLS without verification when %s=%s', (inputKey, inputValue) => {
      process.env[inputKey] = inputValue;

      expect(signaler.getDatabaseConfigFromSource(mockSourceConnector)?.ssl).toEqual({ rejectUnauthorized: false });
    });

    it('connects without TLS otherwise', () => {
      expect(signaler.getDatabaseConfigFromSource(mockSourceConnector)?.ssl).toBeUndefined();
    });
  });

  describe('createSignalSQL', () => {
    const signaler = new DatabaseSnapshotSignaler();

    it('refuses a service or schema that is not a plain identifier', () => {
      expect(() => signaler.createSignalSQL('orders-service; drop', 'id', ['t'])).toThrow('Invalid signal table name');
      expect(() => signaler.createSignalSQL('orders_service', 'id', ['t'], 'public; drop')).toThrow(
        'Invalid schema name',
      );
    });

    it('defaults to the public schema', () => {
      expect(signaler.createSignalSQL('s', 'id', ['a', 'b']).values[2]).toBe(
        '{"data-collections":["public.a","public.b"]}',
      );
    });
  });

  describe('isSnapshotNeeded', () => {
    const signaler = new DatabaseSnapshotSignaler();

    it('is needed when fields.whitelist gains columns', () => {
      const actual = signaler.isSnapshotNeeded(
        { 'fields.whitelist': 'id,name' },
        { 'fields.whitelist': 'id, name,email' },
      );

      expect(actual).toEqual({ needed: true, reason: 'New columns added: email', newColumns: ['email'] });
    });

    it('reads the filterColumns transform of a sink without fields.whitelist', () => {
      const actual = signaler.isSnapshotNeeded(
        { 'transforms.filterColumns.include': 'id' },
        { 'transforms.filterColumns.include': 'id,total' },
      );

      expect(actual).toMatchObject({ needed: true, newColumns: ['total'] });
    });

    it('is not needed when columns are removed, swapped one for one, or absent', () => {
      expect(signaler.isSnapshotNeeded({ 'fields.whitelist': 'id,name' }, { 'fields.whitelist': 'id' })).toEqual({
        needed: false,
      });
      expect(signaler.isSnapshotNeeded({ 'fields.whitelist': 'id,a' }, { 'fields.whitelist': 'id,b' })).toEqual({
        needed: false,
      });
      expect(signaler.isSnapshotNeeded(null, undefined)).toEqual({ needed: false });
    });

    it('is not needed when a longer list only repeats known columns', () => {
      expect(signaler.isSnapshotNeeded({ 'fields.whitelist': 'id' }, { 'fields.whitelist': 'id,id' })).toEqual({
        needed: false,
      });
    });
  });
});
