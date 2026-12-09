import { describe, expect, it } from 'vitest';
import { validateConfig } from '../config-validator.js';
import { logger } from '../../logger/logger.js';

logger.level = 'silent';

const configWithColumnExcludeList = (columnExcludeList: unknown): unknown => ({
  connectors: {
    accounts_service: {
      db_name: 'accounts_service',
      connector_name: 'app-accounts-all-events-connector',
      tables: ['users', 'roles'],
      column_exclude_list: columnExcludeList,
    },
  },
});

describe('validateConfig', () => {
  it('refuses a configuration that is not an object', () => {
    expect(() => validateConfig(null)).toThrow('Configuration must be a valid object');
    expect(() => validateConfig('yaml')).toThrow('Configuration must be a valid object');
  });

  it('requires connectors', () => {
    expect(() => validateConfig({})).toThrow('connectors configuration is required');
  });

  it('requires kafka_connect to be an object when present', () => {
    expect(() => validateConfig({ connectors: {}, kafka_connect: 'http://x' })).toThrow(
      'kafka_connect must be an object',
    );
  });

  it('skips target-only services', () => {
    expect(() => validateConfig({ connectors: { target: { db_name: 'target' } } })).not.toThrow();
  });

  // Without connector_name a service is target-only, so only these two can be missing on a source.
  it.each(['db_name', 'tables'])('requires %s on a source service', (field) => {
    const inputService: Record<string, unknown> = { db_name: 'd', connector_name: 'c', tables: ['t'] };
    delete inputService[field];

    expect(() => validateConfig({ connectors: { s: inputService } })).toThrow(`${field} is required for connector s`);
  });

  it('requires a non-empty tables array', () => {
    expect(() =>
      validateConfig({ connectors: { s: { db_name: 'd', connector_name: 'c', tables: 'orders' } } }),
    ).toThrow('tables must be a non-empty array for connector s');
  });

  describe('column_exclude_list', () => {
    it('accepts table.column entries of captured tables', () => {
      expect(() => validateConfig(configWithColumnExcludeList('users.password_hash, roles.name'))).not.toThrow();
    });

    it('accepts a service that excludes nothing', () => {
      expect(() => validateConfig(configWithColumnExcludeList(undefined))).not.toThrow();
    });

    it('refuses a value that is not a string', () => {
      expect(() => validateConfig(configWithColumnExcludeList(['users.salt']))).toThrow(
        'column_exclude_list must be a string for connector accounts_service',
      );
    });

    it('refuses an entry that is not table.column', () => {
      expect(() => validateConfig(configWithColumnExcludeList('public.users.salt'))).toThrow(
        'column_exclude_list entry "public.users.salt" of connector accounts_service must be table.column',
      );
      expect(() => validateConfig(configWithColumnExcludeList('users.pass.*'))).toThrow(/must be table\.column/);
    });

    it('refuses an entry naming a table the connector does not capture', () => {
      expect(() => validateConfig(configWithColumnExcludeList('sessions.token'))).toThrow(
        'column_exclude_list entry "sessions.token" of connector accounts_service names a table not in tables',
      );
    });
  });
});
