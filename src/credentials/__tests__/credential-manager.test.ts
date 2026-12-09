import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  CredentialManager,
  DEFAULT_CREDENTIAL_DEFAULTS,
  mapDbSecret,
  readDbConfigEntries,
} from '../credential-manager.js';
import { SecretProviderFactory } from '../../secrets/secret-provider-factory.js';
import type { SecretValue } from '../../secrets/secret-provider.js';
import { logger } from '../../logger/logger.js';
import { isolateEnv } from '../../../test/helpers/env.js';

logger.level = 'silent';

const FAKE_PROVIDER = 'fake';

/** Registers a provider serving `secrets` by name; a missing name rejects. */
const registerFakeProvider = (secrets: Record<string, SecretValue>) => {
  const getSecret = vi.fn(async (name: string) => {
    if (!(name in secrets)) throw new Error(`secret ${name} not found`);
    return secrets[name];
  });
  SecretProviderFactory.register(FAKE_PROVIDER, () => ({ getSecret }));
  process.env.SECRET_PROVIDER = FAKE_PROVIDER;
  return getSecret;
};

describe('mapDbSecret', () => {
  it('maps the upper-case keys and defaults the schema to public', () => {
    expect(mapDbSecret({ HOST: 'h', PORT: 5432, USER_NAME: 'u', PASSWORD: 'p', DB_NAME: 'physical' })).toEqual({
      db_host: 'h',
      db_port: '5432',
      db_user: 'u',
      db_pass: 'p',
      db_schema: 'public',
      db_name: 'physical',
    });
  });

  it('accepts lower-case username / password and a schema', () => {
    expect(mapDbSecret({ username: 'u', password: 'p', SCHEMA: 'orders' })).toMatchObject({
      db_user: 'u',
      db_pass: 'p',
      db_schema: 'orders',
    });
  });

  it('maps a non-object secret to an empty credential', () => {
    expect(mapDbSecret('plain-text')).toEqual({
      db_host: undefined,
      db_port: undefined,
      db_user: undefined,
      db_pass: undefined,
      db_schema: 'public',
      db_name: undefined,
    });
  });
});

describe('readDbConfigEntries', () => {
  it('reads JSON DB_CONFIG_* entries with db_name, skipping SECRET/ENV names, non-JSON and empty values', () => {
    const actual = readDbConfigEntries({
      DB_CONFIG_ORDERS: '{"db_name":"orders_db","schema":"sales","master_path":"db/master"}',
      DB_CONFIG_SECRET_PREFIX: 'db',
      DB_CONFIG_ENV: '{"db_name":"ignored"}',
      DB_CONFIG_BROKEN: 'not json',
      DB_CONFIG_NO_NAME: '{"schema":"x"}',
      DB_CONFIG_EMPTY: '',
      OTHER: '{"db_name":"x"}',
    });

    expect(actual).toEqual([
      { envKey: 'DB_CONFIG_ORDERS', db_name: 'orders_db', schema: 'sales', master_path: 'db/master' },
    ]);
  });
});

describe('CredentialManager', () => {
  let restoreEnv: () => void;

  beforeEach(() => {
    restoreEnv = isolateEnv();
  });

  afterEach(() => {
    SecretProviderFactory.unregister(FAKE_PROVIDER);
    restoreEnv();
  });

  describe('mode selection', () => {
    it('reads the environment locally without SECRET_PROVIDER and with SECRET_PROVIDER=env', () => {
      expect(new CredentialManager().usesEnvironment()).toBe(true);
      process.env.NODE_ENV = 'production';
      process.env.SECRET_PROVIDER = 'env';
      expect(new CredentialManager().usesEnvironment()).toBe(true);
    });

    it('reads a secret provider when one is named, or in a deployed environment', () => {
      process.env.SECRET_PROVIDER = 'vault';
      expect(new CredentialManager().usesEnvironment()).toBe(false);
      delete process.env.SECRET_PROVIDER;
      process.env.NODE_ENV = 'production';
      expect(new CredentialManager().usesEnvironment()).toBe(false);
    });
  });

  describe('environment mode', () => {
    it('falls back to the package defaults', async () => {
      const actual = await new CredentialManager().load();

      expect(actual).toEqual({
        application: {
          project_name: 'app',
          kafka_connect_url: 'http://localhost:8083',
          base_db_host: 'localhost',
          base_db_port: '5432',
          base_db_username: 'postgres',
          base_db_password: 'postgres',
          kafka_url: 'localhost:9092',
          aws_msk_username: '',
          aws_msk_password: '',
          enable_kafka_sasl: 'false',
          kafka_sasl_mechanism: '',
          kafka_security_protocol: '',
        },
        databases: {},
      });
    });

    it('uses the defaults the caller passes', async () => {
      const actual = await new CredentialManager({
        projectName: 'shop',
        dbHost: 'pg',
        dbUser: 'u',
        dbPassword: 'p',
      }).load();

      expect(actual.application).toMatchObject({
        project_name: 'shop',
        base_db_host: 'pg',
        base_db_username: 'u',
        base_db_password: 'p',
      });
    });

    it('reads every application variable', async () => {
      Object.assign(process.env, {
        PROJECT_NAME: 'shop',
        KAFKA_CONNECT_URL: 'http://connect:8083',
        DB_HOST: 'db',
        DB_PORT: '6432',
        DB_USERNAME: 'app',
        DB_PASSWORD: 'app-pw',
        KAFKA_URL: 'kafka:9092',
        AWS_MSK_USERNAME: 'msk-user',
        AWS_MSK_PASSWORD: 'msk-pw',
        ENABLE_KAFKA_SASL: 'true',
        KAFKA_SASL_MECHANISM: 'PLAIN',
        KAFKA_SECURITY_PROTOCOL: 'SASL_SSL',
      });

      const actual = await new CredentialManager().loadApplicationCredentials();

      expect(actual).toEqual({
        project_name: 'shop',
        kafka_connect_url: 'http://connect:8083',
        base_db_host: 'db',
        base_db_port: '6432',
        base_db_username: 'app',
        base_db_password: 'app-pw',
        kafka_url: 'kafka:9092',
        aws_msk_username: 'msk-user',
        aws_msk_password: 'msk-pw',
        enable_kafka_sasl: 'true',
        kafka_sasl_mechanism: 'PLAIN',
        kafka_security_protocol: 'SASL_SSL',
      });
    });

    it('prefers BASE_DB_* after DB_*, the Debezium user over the application user, and KAFKA_SASL_* over AWS_MSK_*', async () => {
      Object.assign(process.env, {
        BASE_DB_HOST: 'base-host',
        BASE_DB_PORT: '7000',
        DB_USERNAME: 'app',
        DEBEZIUM_DB_USERNAME: 'replicator',
        DEBEZIUM_DB_PASSWORD: 'repl-pw',
        AWS_MSK_USERNAME: 'msk-user',
        KAFKA_SASL_USERNAME: 'sasl-user',
        KAFKA_SASL_PASSWORD: 'sasl-pw',
      });

      const actual = await new CredentialManager().loadApplicationCredentials();

      expect(actual).toMatchObject({
        base_db_host: 'base-host',
        base_db_port: '7000',
        base_db_username: 'replicator',
        base_db_password: 'repl-pw',
        aws_msk_username: 'sasl-user',
        aws_msk_password: 'sasl-pw',
      });
    });

    it('passes the Kafka TLS settings through only when they are set', async () => {
      process.env.KAFKA_SSL_TRUSTSTORE_LOCATION = '/certs/t.jks';
      process.env.KAFKA_SSL_KEYSTORE_PASSWORD = '';

      const actual = await new CredentialManager().loadApplicationCredentials();

      expect(actual.kafka_ssl_truststore_location).toBe('/certs/t.jks');
      expect('kafka_ssl_keystore_password' in actual).toBe(false);
      expect('kafka_ssl_endpoint_identification_algorithm' in actual).toBe(false);
    });

    it('keys DB_CONFIG_* databases by physical name and by logical service key, the logical key winning', async () => {
      Object.assign(process.env, {
        DB_HOST: 'db',
        DEBEZIUM_DB_USERNAME: 'replicator',
        DEBEZIUM_DB_PASSWORD: 'repl-pw',
        DB_SCHEMA: 'fallback_schema',
        DB_CONFIG_ORDERS: '{"db_name":"shared_db","schema":"orders"}',
        DB_CONFIG_AUDIT_LOG: '{"db_name":"shared_db"}',
      });

      const actual = await new CredentialManager().loadDatabaseCredentials(['ignored_in_env_mode']);

      expect(actual.orders_service).toEqual({
        db_host: 'db',
        db_user: 'replicator',
        db_pass: 'repl-pw',
        db_port: '5432',
        db_name: 'shared_db',
        db_schema: 'orders',
      });
      expect(actual.audit_log_service.db_schema).toBe('fallback_schema');
      expect(Object.keys(actual).sort()).toEqual(['audit_log_service', 'orders_service', 'shared_db']);
    });

    it('uses the configured suffix for logical keys', async () => {
      process.env.DB_CONFIG_ORDERS = '{"db_name":"orders_db"}';

      const actual = await new CredentialManager({ serviceKeySuffix: '' }).loadDatabaseCredentials();

      expect(Object.keys(actual).sort()).toEqual(['orders', 'orders_db']);
    });
  });

  describe('secret provider mode', () => {
    it('reads the Kafka secret, the variables second, and leaves database fallbacks empty when deployed', async () => {
      process.env.NODE_ENV = 'production';
      registerFakeProvider({
        'kafka/creds': {
          kafka_connect_url: 'http://connect.internal:8083',
          base_db_host: 'rds',
          kafka_url: 'b-1:9096',
          username: 'msk-user',
          password: 'msk-pw',
        },
      });
      Object.assign(process.env, { KAFKA_CONNECT_SECRET: 'kafka/creds', PROJECT_NAME: 'shop', DB_SSL: 'true' });

      const actual = await new CredentialManager().loadApplicationCredentials();

      expect(actual).toMatchObject({
        project_name: 'shop',
        kafka_connect_url: 'http://connect.internal:8083',
        base_db_host: 'rds',
        base_db_port: '5432',
        base_db_username: '',
        base_db_password: '',
        kafka_url: 'b-1:9096',
        aws_msk_username: 'msk-user',
        aws_msk_password: 'msk-pw',
        enable_kafka_sasl: 'true',
        kafka_sasl_mechanism: 'SCRAM-SHA-512',
        kafka_security_protocol: 'SASL_SSL',
        kafka_ssl_endpoint_identification_algorithm: 'https',
        db_ssl: 'true',
      });
    });

    it('lets SASL variables override the Kafka secret and uses local fallbacks locally', async () => {
      registerFakeProvider({ k: { enable_kafka_sasl: 'true', kafka_sasl_mechanism: 'PLAIN' } });
      Object.assign(process.env, { KAFKA_CONNECT_SECRET: 'k', ENABLE_KAFKA_SASL: 'false' });

      const actual = await new CredentialManager({ dbHost: 'local-pg' }).loadApplicationCredentials();

      expect(actual).toMatchObject({
        project_name: 'app',
        kafka_connect_url: 'http://localhost:8083',
        base_db_host: 'local-pg',
        base_db_username: 'postgres',
        base_db_password: 'postgres',
        kafka_url: 'localhost:9092',
        enable_kafka_sasl: 'false',
        kafka_sasl_mechanism: 'PLAIN',
        kafka_security_protocol: '',
      });
    });

    it('works without a Kafka secret, reading the environment', async () => {
      process.env.NODE_ENV = 'production';
      const mockGetSecret = registerFakeProvider({});
      Object.assign(process.env, {
        KAFKA_CONNECT_URL: 'http://c:8083',
        DB_HOST: 'h',
        DB_USERNAME: 'u',
        DB_PASSWORD: 'p',
        KAFKA_URL: 'k:9092',
      });

      const actual = await new CredentialManager().loadApplicationCredentials();

      expect(actual).toMatchObject({
        kafka_connect_url: 'http://c:8083',
        base_db_host: 'h',
        base_db_username: 'u',
        kafka_url: 'k:9092',
      });
      expect(mockGetSecret).not.toHaveBeenCalled();
    });

    it('ignores a Kafka secret that is not an object', async () => {
      registerFakeProvider({ k: 'plain' });
      process.env.KAFKA_CONNECT_SECRET = 'k';

      const actual = await new CredentialManager().loadApplicationCredentials();

      expect(actual.kafka_connect_url).toBe('http://localhost:8083');
    });

    it('loads no databases without DB_CONFIG_SECRET_PREFIX', async () => {
      const mockGetSecret = registerFakeProvider({});

      const actual = await new CredentialManager().loadDatabaseCredentials(['orders_db']);

      expect(actual).toEqual({});
      expect(mockGetSecret).not.toHaveBeenCalled();
    });

    it('reads <prefix>/<name> for the configured and the DB_CONFIG_DATABASES names, skipping a failed secret', async () => {
      const mockGetSecret = registerFakeProvider({
        'db/orders_db': {
          HOST: 'orders-host',
          PORT: '5432',
          USER_NAME: 'orders',
          PASSWORD: 'o-pw',
          DB_NAME: 'shared_db',
          SCHEMA: 'orders',
        },
        'db/extra_db': { HOST: 'extra-host' },
      });
      Object.assign(process.env, { DB_CONFIG_SECRET_PREFIX: 'db', DB_CONFIG_DATABASES: 'extra_db, orders_db,' });

      const actual = await new CredentialManager().loadDatabaseCredentials(['orders_db', 'missing_db']);

      expect(actual).toEqual({
        orders_db: {
          db_host: 'orders-host',
          db_port: '5432',
          db_user: 'orders',
          db_pass: 'o-pw',
          db_schema: 'orders',
          db_name: 'shared_db',
        },
        extra_db: {
          db_host: 'extra-host',
          db_port: undefined,
          db_user: undefined,
          db_pass: undefined,
          db_schema: 'public',
          db_name: undefined,
        },
      });
      expect(mockGetSecret).toHaveBeenCalledTimes(3);
    });

    it('replaces the user with the replication user of master_path, and keeps the service user when it fails', async () => {
      registerFakeProvider({
        'db/orders_db': { USER_NAME: 'orders', PASSWORD: 'o-pw' },
        'db/billing_db': { USER_NAME: 'billing', PASSWORD: 'b-pw' },
        'db/orders/master': { username: 'replicator', password: 'r-pw' },
      });
      Object.assign(process.env, {
        DB_CONFIG_SECRET_PREFIX: 'db',
        DB_CONFIG_ORDERS: '{"db_name":"orders_db","master_path":"db/orders/master"}',
        DB_CONFIG_BILLING: '{"db_name":"billing_db","master_path":"db/billing/absent"}',
      });

      const actual = await new CredentialManager().loadDatabaseCredentials(['orders_db', 'billing_db']);

      expect(actual.orders_db).toMatchObject({ db_user: 'replicator', db_pass: 'r-pw' });
      expect(actual.billing_db).toMatchObject({ db_user: 'billing', db_pass: 'b-pw' });
    });

    it('keeps the service user when the master secret is not an object', async () => {
      registerFakeProvider({ 'db/orders_db': { USER_NAME: 'orders' }, master: 'plain' });
      Object.assign(process.env, {
        DB_CONFIG_SECRET_PREFIX: 'db',
        DB_CONFIG_ORDERS: '{"db_name":"orders_db","master_path":"master"}',
      });

      const actual = await new CredentialManager().loadDatabaseCredentials(['orders_db']);

      expect(actual.orders_db.db_user).toBe('orders');
    });

    it('creates the provider once for both steps', async () => {
      const mockCreator = vi.fn(() => ({ getSecret: async () => ({ HOST: 'h' }) }));
      SecretProviderFactory.register(FAKE_PROVIDER, mockCreator);
      Object.assign(process.env, {
        SECRET_PROVIDER: FAKE_PROVIDER,
        KAFKA_CONNECT_SECRET: 'k',
        DB_CONFIG_SECRET_PREFIX: 'db',
      });

      const actual = await new CredentialManager().load(['orders_db']);

      expect(actual.databases.orders_db.db_host).toBe('h');
      expect(mockCreator).toHaveBeenCalledTimes(1);
    });
  });

  it('exposes neutral package defaults', () => {
    expect(DEFAULT_CREDENTIAL_DEFAULTS).toMatchObject({
      projectName: 'app',
      dbHost: 'localhost',
      serviceKeySuffix: '_service',
    });
  });
});
