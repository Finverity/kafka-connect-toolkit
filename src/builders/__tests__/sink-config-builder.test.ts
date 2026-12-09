import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { SinkConfigBuilder, resolveJdbcSinkConnectorClass } from '../sink-config-builder.js';
import { logger } from '../../logger/logger.js';
import { isolateEnv } from '../../../test/helpers/env.js';
import type { BuilderCredentials, ConnectorDefinition, DataShareConfig, ServiceConfig } from '../../types.js';

logger.level = 'silent';

const mockConnectors = (): Record<string, ServiceConfig> => ({
  customers_service: { db_name: 'customers_db', connector_name: 'c', tables: ['customers'] },
  orders_service: {
    db_name: 'orders_db',
    db_host: 'orders-host',
    db_port: '5433',
    db_user: 'writer',
    db_password: 'pw',
  },
});

const build = (
  dataShare: Partial<DataShareConfig>,
  connectors: Record<string, ServiceConfig> = mockConnectors(),
  credentials: BuilderCredentials = {},
): ConnectorDefinition => {
  const actual = new SinkConfigBuilder(
    'shop',
    'customers_service',
    { source_table: 'customers', target_database: 'orders_service', ...dataShare } as DataShareConfig,
    connectors,
    credentials,
  ).build();
  if ('skip' in actual) throw new Error(`unexpected skip: ${actual.reason}`);
  return actual;
};

describe('SinkConfigBuilder', () => {
  let restoreEnv: () => void;

  beforeEach(() => {
    restoreEnv = isolateEnv();
  });

  afterEach(() => restoreEnv());

  it('refuses a source service that is not configured', () => {
    expect(
      () =>
        new SinkConfigBuilder('shop', 'missing_service', { source_table: 't', target_database: 'x' }, mockConnectors()),
    ).toThrow('Source service configuration not found: missing_service');
  });

  it('names the connector after the target table, source and target, cleaning the table name', () => {
    expect(build({}).name).toBe('shop-sink-customers-from-customers_service-to-orders_service');
    expect(build({ target_table: 'customer_replicas' }).name).toBe(
      'shop-sink-customer-replicas-from-customers_service-to-orders_service',
    );
  });

  it('subscribes to <topic_prefix>.<source schema>.<table> and names the DLQ and consumer group', () => {
    const actual = build({}).config;

    expect(actual.topics).toBe('dbz.shop.public.customers');
    expect(actual['errors.deadletterqueue.topic.name']).toBe(
      'shop-sink-customers-from-customers_service-to-orders_service-dlq',
    );
    expect(actual['consumer.override.group.id']).toBe('shop.orders_service.sink');
  });

  it('follows the source topic_prefix in the topic and the consumer group', () => {
    const inputConnectors = mockConnectors();
    inputConnectors.customers_service.topic_prefix = 'dbz.legacy';

    const actual = build({}, inputConnectors).config;

    expect(actual.topics).toBe('dbz.legacy.public.customers');
    expect(actual['consumer.override.group.id']).toBe('legacy.orders_service.sink');
  });

  it('reads the source schema from the credentials of the source database', () => {
    const actual = build({}, mockConnectors(), { databases: { customers_db: { db_schema: 'customers' } } }).config;

    expect(actual.topics).toBe('dbz.shop.customers.customers');
  });

  it('quotes a non-public target schema in table.name.format', () => {
    const inputConnectors = mockConnectors();
    inputConnectors.orders_service.schema = 'orders';

    expect(build({ target_table: 'customer_replicas' }, inputConnectors).config['table.name.format']).toBe(
      '"orders"."customer_replicas"',
    );
    expect(build({}).config['table.name.format']).toBe('customers');
  });

  describe('primary key', () => {
    it('takes primary_key_field first', () => {
      expect(build({ primary_key_field: 'code', columns: ['id', 'code'] }).config['pk.fields']).toBe('code');
    });

    it('then the table_primary_keys of the source service', () => {
      const inputConnectors = mockConnectors();
      inputConnectors.customers_service.table_primary_keys = { customers: 'customer_no' };

      expect(build({ columns: ['id'] }, inputConnectors).config['primary.key.fields']).toBe('customer_no');
    });

    it('then a usual key name among the columns, in priority order', () => {
      expect(build({ columns: ['name', 'customers_id', 'uuid'] }).config['pk.fields']).toBe('uuid');
      expect(build({ columns: ['name', 'customers_id'] }).config['pk.fields']).toBe('customers_id');
      expect(build({ columns: ['name', 'primary_key', 'id'] }).config['pk.fields']).toBe('id');
    });

    it('then the first column, then id', () => {
      expect(build({ columns: ['code', 'name'] }).config['pk.fields']).toBe('code');
      expect(build({}).config).toMatchObject({
        'primary.key.mode': 'record_key',
        'primary.key.fields': 'id',
        'pk.mode': 'record_key',
        'pk.fields': 'id',
      });
    });
  });

  it('connects to the target database with its credentials, mapped to the physical database', () => {
    const actual = build({}, mockConnectors(), { databases: { orders_db: { db_name: 'shared_db' } } }).config;

    expect(actual).toMatchObject({
      'connection.url': 'jdbc:postgresql://orders-host:5433/shared_db?stringtype=unspecified',
      'connection.user': 'writer',
      'connection.username': 'writer',
      'connection.password': 'pw',
      'dialect.name': 'PostgreSqlDatabaseDialect',
    });
  });

  it('uses the Confluent sink with fields.whitelist by default', () => {
    const actual = build({ columns: ['id', 'name'] }).config;

    expect(resolveJdbcSinkConnectorClass()).toBe('io.confluent.connect.jdbc.JdbcSinkConnector');
    expect(actual['connector.class']).toBe('io.confluent.connect.jdbc.JdbcSinkConnector');
    expect(actual['fields.whitelist']).toBe('id,name');
  });

  it('sends an empty fields.whitelist on the Confluent sink when no columns are listed', () => {
    expect(build({}).config['fields.whitelist']).toBe('');
  });

  it('uses the class of JDBC_SINK_CONNECTOR_CLASS and drops fields.whitelist on a non-Confluent sink', () => {
    process.env.JDBC_SINK_CONNECTOR_CLASS = 'io.debezium.connector.jdbc.JdbcSinkConnector';

    const actual = build({ columns: ['id', 'name'] }).config;

    expect(actual['connector.class']).toBe('io.debezium.connector.jdbc.JdbcSinkConnector');
    expect('fields.whitelist' in actual).toBe(false);
    expect(actual['transforms.filterColumns.include']).toBe('id,name');
  });

  it('unwraps the after image and filters columns only when columns are listed', () => {
    expect(build({ columns: ['id'] }).config).toMatchObject({
      transforms: 'extractAfter,filterColumns',
      'transforms.extractAfter.type': 'org.apache.kafka.connect.transforms.ExtractField$Value',
      'transforms.extractAfter.field': 'after',
      'transforms.filterColumns.type': 'org.apache.kafka.connect.transforms.ReplaceField$Value',
    });
    expect(build({}).config.transforms).toBe('extractAfter');
  });

  it('uses the production profile by default and the low-CPU profile with CPU_OPTIMIZED=true', () => {
    const actualProduction = build({}).config;
    process.env.CPU_OPTIMIZED = 'true';
    const actualLocal = build({}).config;

    expect(actualProduction).toMatchObject({
      'batch.size': '50',
      'connection.backoff.ms': '5000',
      'connection.pool.max.size': '10',
    });
    expect(actualLocal).toMatchObject({
      'batch.size': '200',
      'connection.backoff.ms': '10000',
      'connection.pool.max.size': '5',
    });
    expect(actualLocal['consumer.override.max.poll.interval.ms']).toBe('2147483647');
  });

  it('sets plaintext topic and consumer security when SASL is off', () => {
    const actual = build({}, mockConnectors(), { kafka_url: 'kafka:9092' }).config;

    expect(actual).toMatchObject({
      'confluent.topic.bootstrap.servers': 'kafka:9092',
      'confluent.topic.security.protocol': 'PLAINTEXT',
      'consumer.override.security.protocol': 'PLAINTEXT',
    });
    expect('producer.override.security.protocol' in actual).toBe(false);
  });

  it('sets SASL on the topic, consumer and producer clients when SASL is on', () => {
    const actual = build({}, mockConnectors(), {
      enable_kafka_sasl: true,
      kafka_sasl_mechanism: 'PLAIN',
      aws_msk_username: 'u',
      aws_msk_password: 'p',
    }).config;

    for (const prefix of ['confluent.topic', 'consumer.override', 'producer.override']) {
      expect(actual[`${prefix}.sasl.mechanism`]).toBe('PLAIN');
      expect(actual[`${prefix}.security.protocol`]).toBe('SASL_SSL');
    }
  });

  describe('skipped sinks', () => {
    it.each([
      [{ source_table: '' }, 'source_table is required for sink connector'],
      [{ target_database: '' }, 'target_database is required for sink connector'],
      [{ target_database: 'unknown_service' }, 'Invalid target database configuration: unknown_service'],
      [{ target_dialect: 'oracle' }, 'Unsupported database dialect: oracle'],
    ])('reports %o as skipped instead of throwing', (inputDataShare, expectedReason) => {
      const actual = new SinkConfigBuilder(
        'shop',
        'customers_service',
        { source_table: 'customers', target_database: 'orders_service', ...inputDataShare },
        mockConnectors(),
      ).build();

      expect(actual).toMatchObject({ skip: true, reason: expectedReason });
    });

    it('reports a target that exists but has no db_name', () => {
      const inputConnectors = mockConnectors();
      inputConnectors.orders_service.db_name = '';

      const actual = new SinkConfigBuilder(
        'shop',
        'customers_service',
        { source_table: 'customers', target_database: 'orders_service' },
        inputConnectors,
      ).build();

      expect(actual).toMatchObject({ skip: true, reason: 'Invalid target database configuration: orders_service' });
    });
  });

  it('falls back to public for the target schema when the target is unknown', () => {
    const builder = new SinkConfigBuilder(
      'shop',
      'customers_service',
      { source_table: 'c', target_database: 'nope' },
      mockConnectors(),
    );

    expect(builder.resolveTargetSchema()).toBe('public');
    expect(() => builder.buildDatabaseConnection()).toThrow('Target database configuration not found: nope');
  });
});
