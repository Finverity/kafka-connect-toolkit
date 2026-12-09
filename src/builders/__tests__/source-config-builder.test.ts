import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { SourceConfigBuilder } from '../source-config-builder.js';
import { loadConfig } from '../../config/config-loader.js';
import { logger } from '../../logger/logger.js';
import { SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES, isolateEnv } from '../../../test/helpers/env.js';
import type { BuilderCredentials, ConnectorProperties, ServiceConfig } from '../../types.js';

logger.level = 'silent';

const CUSTOMER_SECRET_COLUMNS = ['password_hash', 'reset_token'];

/** The customers_service entry exactly as the config loader renders it. */
const loadCustomersServiceConfig = (): ServiceConfig =>
  loadConfig(SHOP_CONFIG, SHOP_TEMPLATE_VARIABLES).connectors.customers_service;

const buildSourceConfig = (
  serviceConfig: ServiceConfig,
  credentials: BuilderCredentials = {},
  serviceName = 'customers_service',
): ConnectorProperties => new SourceConfigBuilder('shop', serviceName, serviceConfig, {}, credentials).build().config;

/**
 * Debezium matches every `column.exclude.list` entry as an ANCHORED regular expression against the
 * fully-qualified `schema.table.column` name; this reproduces that match.
 */
const isExcludedByDebezium = (columnExcludeList: string, fullyQualifiedColumn: string): boolean =>
  columnExcludeList.split(',').some((pattern) => new RegExp(`^(?:${pattern})$`).test(fullyQualifiedColumn));

describe('SourceConfigBuilder', () => {
  let restoreEnv: () => void;

  beforeEach(() => {
    restoreEnv = isolateEnv();
  });

  afterEach(() => restoreEnv());

  describe('column.exclude.list', () => {
    it('qualifies every table.column entry with the schema of the service', () => {
      const inputServiceConfig = {
        db_name: 'accounts',
        tables: ['users'],
        column_exclude_list: 'users.password_hash, users.salt',
      };

      const actual = buildSourceConfig(inputServiceConfig)['column.exclude.list'];

      expect(actual).toBe('public.users.password_hash,public.users.salt');
    });

    it('uses the schema of a single-database deployment, from the per-service credentials', () => {
      const inputServiceConfig = { db_name: 'accounts', tables: ['users'], column_exclude_list: 'users.salt' };
      const inputCredentials = { databases: { accounts: { db_name: 'shared_db', db_schema: 'accounts_schema' } } };

      const actual = buildSourceConfig(inputServiceConfig, inputCredentials)['column.exclude.list'];

      expect(actual).toBe('accounts_schema.users.salt');
    });

    it('ignores empty entries left by a trailing or doubled comma', () => {
      const actual = buildSourceConfig({ db_name: 'accounts', tables: ['users'], column_exclude_list: 'users.salt,,' });

      expect(actual['column.exclude.list']).toBe('public.users.salt');
    });

    it('leaves column.exclude.list out when the service excludes nothing', () => {
      const actual = buildSourceConfig({ db_name: 'orders', tables: ['orders'] });

      expect('column.exclude.list' in actual).toBe(false);
    });

    describe('customers_service fixture', () => {
      it('excludes exactly the secret columns of customers from the CDC topic', () => {
        const expected = CUSTOMER_SECRET_COLUMNS.map((column) => `public.customers.${column}`).sort();

        const actual = buildSourceConfig(loadCustomersServiceConfig())['column.exclude.list'].split(',').sort();

        expect(actual).toEqual(expected);
      });

      it('has every excluded column matched by Debezium, in any schema', () => {
        const inputServiceConfig = loadCustomersServiceConfig();

        for (const schema of ['public', 'customers_schema']) {
          const actual = buildSourceConfig({ ...inputServiceConfig, schema })['column.exclude.list'];
          for (const column of CUSTOMER_SECRET_COLUMNS) {
            expect(isExcludedByDebezium(actual, `${schema}.customers.${column}`)).toBe(true);
          }
        }
      });

      it('keeps every column a sink reads, including the ones that share a prefix', () => {
        const actual = buildSourceConfig(loadCustomersServiceConfig())['column.exclude.list'];

        for (const column of ['uuid', 'email', 'name', 'deleted_at', 'reset_token_expires_at', 'password_hash_algo']) {
          expect(isExcludedByDebezium(actual, `public.customers.${column}`)).toBe(false);
        }
      });

      it('has no sink replicating an excluded column', () => {
        const inputServiceConfig = loadCustomersServiceConfig();

        const actual = Object.entries(inputServiceConfig.data_sharing ?? {})
          .filter(([, dataShare]) => dataShare.source_table === 'customers')
          .flatMap(([name, dataShare]) =>
            (dataShare.columns ?? [])
              .filter((column) => CUSTOMER_SECRET_COLUMNS.includes(column))
              .map((column) => `${name}.${column}`),
          );

        expect(actual).toEqual([]);
      });
    });
  });

  describe('build', () => {
    const inputService: ServiceConfig = {
      db_name: 'orders_db',
      db_host: 'orders-host',
      db_port: 6432,
      db_user: 'replicator',
      db_password: 'pw',
      tables: ['orders', 'order_items'],
    };

    it('names the connector, slot, publication and server after the project and service', () => {
      const actual = new SourceConfigBuilder('shop', 'orders_service', inputService).build();

      expect(actual.name).toBe('shop-source-orders_service-all-events');
      expect(actual.config).toMatchObject({
        'connector.class': 'io.debezium.connector.postgresql.PostgresConnector',
        'slot.name': 'dbz_slot_shop_orders_service_all',
        'publication.name': 'dbz_publication_shop_orders_service_all',
        'database.server.name': 'shop_orders_service_events',
        'topic.prefix': 'dbz.shop',
        'signal.kafka.topic': 'dbz.shop.signal',
        'heartbeat.topics.prefix': 'shop.heartbeat.orders_service',
      });
    });

    it('uses the service connection settings first', () => {
      const actual = new SourceConfigBuilder('shop', 'orders_service', inputService, {
        db_host: 'base',
        db_port: 1,
      }).build();

      expect(actual.config).toMatchObject({
        'database.hostname': 'orders-host',
        'database.port': '6432',
        'database.user': 'replicator',
        'database.password': 'pw',
        'database.dbname': 'orders_db',
      });
    });

    it('falls back to the base connection, then to localhost:5432 postgres', () => {
      const inputBare: ServiceConfig = { db_name: 'orders_db', tables: ['orders'] };

      const actualBase = new SourceConfigBuilder('shop', 'orders_service', inputBare, {
        db_host: 'base-host',
        db_port: '7000',
        db_user: 'base-user',
        db_password: 'base-pw',
      }).build().config;
      const actualDefault = new SourceConfigBuilder('shop', 'orders_service', inputBare).build().config;

      expect(actualBase).toMatchObject({
        'database.hostname': 'base-host',
        'database.port': '7000',
        'database.user': 'base-user',
        'database.password': 'base-pw',
      });
      expect(actualDefault).toMatchObject({
        'database.hostname': 'localhost',
        'database.port': '5432',
        'database.user': 'postgres',
        'database.password': '',
      });
    });

    it('maps the logical database to the physical one the credentials name', () => {
      const actual = new SourceConfigBuilder(
        'shop',
        'orders_service',
        inputService,
        {},
        {
          databases: { orders_db: { db_name: 'shared_db', db_schema: 'orders' } },
        },
      ).build().config;

      expect(actual['database.dbname']).toBe('shared_db');
      expect(actual['table.include.list']).toBe(
        'orders.orders,orders.order_items,orders.debezium_heartbeat,orders.debezium_signal_orders_service',
      );
      expect(actual['replica.identity.autoset.values']).toBe('orders.orders:FULL,orders.order_items:FULL');
      expect(actual['signal.data.collection']).toBe('orders.debezium_signal_orders_service');
      expect(actual['heartbeat.action.query']).toBe(
        'UPDATE orders.debezium_heartbeat SET last_heartbeat = CURRENT_TIMESTAMP WHERE id = 1',
      );
    });

    it('honours topic_prefix, slot_name, publication_name and database_server_name overrides', () => {
      const actual = new SourceConfigBuilder('shop', 'orders_service', {
        ...inputService,
        topic_prefix: 'cdc.custom',
        slot_name: 'my_slot',
        publication_name: 'my_pub',
        database_server_name: 'my_server',
      }).build().config;

      expect(actual).toMatchObject({
        'topic.prefix': 'cdc.custom',
        'signal.kafka.topic': 'cdc.custom.signal',
        'slot.name': 'my_slot',
        'publication.name': 'my_pub',
        'database.server.name': 'my_server',
      });
    });

    it('propagates the source type of enum columns, schema-qualified', () => {
      const actual = buildSourceConfig({
        db_name: 'o',
        tables: ['orders'],
        enum_columns: { orders: ['status', 'kind'], items: ['unit'] },
      });

      expect(actual['column.propagate.source.type']).toBe('public.orders.status,public.orders.kind,public.items.unit');
    });

    it('leaves out enum propagation when enum_columns is absent or malformed', () => {
      expect('column.propagate.source.type' in buildSourceConfig({ db_name: 'o', tables: ['orders'] })).toBe(false);
      expect(
        'column.propagate.source.type' in
          buildSourceConfig({
            db_name: 'o',
            tables: ['orders'],
            enum_columns: { orders: 'status' as unknown as string[] },
          }),
      ).toBe(false);
    });

    it('applies the service overrides of heartbeat, batch size, poll interval and snapshot mode', () => {
      const actual = buildSourceConfig({
        db_name: 'o',
        tables: ['orders'],
        heartbeat_interval_ms: 5000,
        max_batch_size: 64,
        poll_interval_ms: 250,
        snapshot_mode: 'initial',
      });

      expect(actual).toMatchObject({
        'heartbeat.interval.ms': '5000',
        'max.batch.size': '64',
        'poll.interval.ms': '250',
        'snapshot.mode': 'initial',
      });
    });

    it('lets custom_connector_properties win over everything, stringified', () => {
      const actual = buildSourceConfig({
        db_name: 'o',
        tables: ['orders'],
        custom_connector_properties: { 'snapshot.fetch.size': 5000, 'tombstones.on.delete': false },
      });

      expect(actual['snapshot.fetch.size']).toBe('5000');
      expect(actual['tombstones.on.delete']).toBe('false');
    });

    it('uses the production profile by default and the low-CPU profile with CPU_OPTIMIZED=true', () => {
      const actualProduction = buildSourceConfig({ db_name: 'o', tables: ['orders'] });
      process.env.CPU_OPTIMIZED = 'true';
      const actualLocal = buildSourceConfig({ db_name: 'o', tables: ['orders'] });

      expect(actualProduction).toMatchObject({
        'snapshot.locking.mode': 'none',
        'snapshot.max.threads': '4',
        'heartbeat.interval.ms': '10000',
        'producer.override.linger.ms': '5',
        'producer.override.batch.size': '131072',
        'snapshot.mode': 'when_needed',
      });
      expect(actualLocal).toMatchObject({
        'snapshot.locking.mode': 'shared',
        'snapshot.max.threads': '1',
        'heartbeat.interval.ms': '30000',
      });
      expect('producer.override.linger.ms' in actualLocal).toBe(false);
    });

    it('sends Kafka settings and plaintext security when SASL is off', () => {
      const actual = buildSourceConfig({ db_name: 'o', tables: ['orders'] }, { kafka_url: 'kafka:9092' });

      expect(actual).toMatchObject({
        'kafka.bootstrap.servers': 'kafka:9092',
        'producer.override.security.protocol': 'PLAINTEXT',
        'signal.kafka.bootstrap.servers': 'kafka:9092',
      });
    });

    it('defaults the signal bootstrap servers to localhost:9092', () => {
      expect(buildSourceConfig({ db_name: 'o', tables: ['orders'] })['signal.kafka.bootstrap.servers']).toBe(
        'localhost:9092',
      );
    });

    it('adds SASL producer properties when SASL is on', () => {
      const actual = buildSourceConfig(
        { db_name: 'o', tables: ['orders'] },
        {
          enable_kafka_sasl: 'true',
          kafka_sasl_mechanism: 'SCRAM-SHA-256',
          aws_msk_username: 'u',
          aws_msk_password: 'p',
        },
      );

      expect(actual).toMatchObject({
        'producer.override.security.protocol': 'SASL_SSL',
        'producer.override.sasl.mechanism': 'SCRAM-SHA-256',
      });
    });
  });
});
