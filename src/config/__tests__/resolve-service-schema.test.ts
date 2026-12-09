import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { resolveServiceSchema } from '../resolve-service-schema.js';
import { isolateEnv } from '../../../test/helpers/env.js';

describe('resolveServiceSchema', () => {
  let restoreEnv: () => void;
  const mockCredentials = { databases: { orders_service: { db_schema: 'credentials_schema' } } };

  beforeEach(() => {
    restoreEnv = isolateEnv();
    process.env.DB_SCHEMA = 'env_schema';
  });

  afterEach(() => restoreEnv());

  it('takes the schema of the service file first', () => {
    expect(resolveServiceSchema({ db_name: 'orders_service', schema: 'yaml_schema' }, mockCredentials)).toBe(
      'yaml_schema',
    );
  });

  it('falls back to the schema of the per-service database credentials', () => {
    expect(resolveServiceSchema({ db_name: 'orders_service' }, mockCredentials)).toBe('credentials_schema');
  });

  it('falls back to DB_SCHEMA when the credentials of the database name no schema', () => {
    expect(resolveServiceSchema({ db_name: 'orders_service' }, { databases: {} })).toBe('env_schema');
  });

  it('falls back to public without a service file, credentials or DB_SCHEMA', () => {
    delete process.env.DB_SCHEMA;

    expect(resolveServiceSchema(undefined, undefined)).toBe('public');
  });
});
