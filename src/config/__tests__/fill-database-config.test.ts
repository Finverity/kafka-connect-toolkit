import { describe, expect, it } from 'vitest';
import { fillMissingDbConfig } from '../fill-database-config.js';
import { logger } from '../../logger/logger.js';
import type { ToolkitConfig } from '../../types.js';

logger.level = 'silent';

const inputConfig = (service: Record<string, unknown>): ToolkitConfig => ({
  kafka_connect: {
    kafka_connect_url: 'x',
    db_host: 'base-host',
    db_port: '5432',
    db_user: 'base-user',
    db_password: 'base-pass',
  },
  connectors: { orders_service: { db_name: 'orders', ...service } },
});

describe('fillMissingDbConfig', () => {
  it('keeps the connection settings the service YAML sets', () => {
    const actual = fillMissingDbConfig(
      inputConfig({ db_host: 'yaml-host', db_port: 6543, db_user: 'yaml-user', db_password: 'yaml-pass' }),
      { orders: { db_host: 'cred-host', db_port: '1', db_user: 'cred-user', db_pass: 'cred-pass' } },
    );

    expect(actual.connectors.orders_service).toMatchObject({
      db_host: 'yaml-host',
      db_port: 6543,
      db_user: 'yaml-user',
      db_password: 'yaml-pass',
    });
  });

  it('takes missing settings from the credentials of the database, db_pass becoming db_password', () => {
    const actual = fillMissingDbConfig(inputConfig({}), {
      orders: { db_host: 'cred-host', db_port: '1111', db_user: 'cred-user', db_pass: 'cred-pass' },
    });

    expect(actual.connectors.orders_service).toMatchObject({
      db_host: 'cred-host',
      db_port: '1111',
      db_user: 'cred-user',
      db_password: 'cred-pass',
    });
  });

  it('falls back to the kafka_connect base connection, also for the literal "null"', () => {
    const actual = fillMissingDbConfig(inputConfig({ db_host: 'null' }), {});

    expect(actual.connectors.orders_service).toMatchObject({
      db_host: 'base-host',
      db_port: '5432',
      db_user: 'base-user',
      db_password: 'base-pass',
    });
  });

  it('mixes the levels field by field', () => {
    const actual = fillMissingDbConfig(inputConfig({ db_user: 'yaml-user' }), { orders: { db_host: 'cred-host' } });

    expect(actual.connectors.orders_service).toMatchObject({
      db_host: 'cred-host',
      db_port: '5432',
      db_user: 'yaml-user',
      db_password: 'base-pass',
    });
  });

  it('returns a copy without undefined keys and leaves the input untouched', () => {
    const input = inputConfig({ schema: undefined });

    const actual = fillMissingDbConfig(input, {});

    expect(input.connectors.orders_service.db_host).toBeUndefined();
    expect('schema' in actual.connectors.orders_service).toBe(false);
  });
});
