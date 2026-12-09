import { KafkaAuthStrategyFactory } from '../auth/kafka-auth-strategy-factory.js';
import type { KafkaAuthStrategy } from '../auth/kafka-auth-strategy.js';
import { parseColumnExcludeList } from '../config/column-exclude-list.js';
import {
  HEARTBEAT_TABLE,
  MAX_INT_32,
  RETRY_NO_LIMIT,
  SIGNAL_TABLE_PREFIX,
  isCpuOptimized,
} from '../config/constants.js';
import { resolveServiceSchema } from '../config/resolve-service-schema.js';
import { logger } from '../logger/logger.js';
import type {
  BuilderCredentials,
  ConnectorDefinition,
  ConnectorProperties,
  KafkaConnectSection,
  ServiceConfig,
} from '../types.js';

const DEFAULT_SNAPSHOT_MODE = 'when_needed';

/** YAML keys a service can set to override the matching Debezium property. */
const SERVICE_OVERRIDES: Array<{ key: keyof ServiceConfig; target: string }> = [
  { key: 'heartbeat_interval_ms', target: 'heartbeat.interval.ms' },
  { key: 'max_batch_size', target: 'max.batch.size' },
  { key: 'poll_interval_ms', target: 'poll.interval.ms' },
  { key: 'snapshot_mode', target: 'snapshot.mode' },
];

/** Builds the Debezium PostgreSQL source connector of one service. */
export class SourceConfigBuilder {
  private readonly schema: string;
  private readonly resolvedDbName: string;
  private readonly authStrategy: KafkaAuthStrategy;

  constructor(
    private readonly projectName: string,
    private readonly serviceName: string,
    private readonly serviceConfig: ServiceConfig,
    private readonly connectionConfig: Partial<KafkaConnectSection> = {},
    private readonly credentials: BuilderCredentials = {},
  ) {
    const perServiceCreds = credentials?.databases?.[serviceConfig.db_name];
    // Schema: service YAML config > per-service DB credentials > DB_SCHEMA > public
    this.schema = resolveServiceSchema(serviceConfig, credentials);
    // Physical database name: credentials may map the logical YAML db_name to another database
    // (e.g. a single-database deployment where every service lives in one database, one schema each).
    this.resolvedDbName = perServiceCreds?.db_name || serviceConfig.db_name;
    this.authStrategy = KafkaAuthStrategyFactory.create(credentials);
  }

  generateSourceName(): string {
    return `${this.projectName}-source-${this.serviceName}-all-events`;
  }

  buildDatabaseConnection(): ConnectorProperties {
    const dbPort = this.serviceConfig.db_port || this.connectionConfig.db_port || 5432;
    const dbHost = this.serviceConfig.db_host || this.connectionConfig.db_host || 'localhost';
    const dbUser = this.serviceConfig.db_user || this.connectionConfig.db_user || 'postgres';
    const dbPassword = this.serviceConfig.db_password || this.connectionConfig.db_password || '';

    return {
      'database.hostname': dbHost,
      'database.port': dbPort.toString(),
      'database.user': dbUser,
      'database.password': dbPassword,
      'database.dbname': this.resolvedDbName,
      // 60s: tolerate a database that is reachable but not yet accepting connections
      // (e.g. still starting up after a restart) instead of timing the connection out.
      'database.connection.timeout.ms': '60000',
      'database.query.timeout.ms': '600000',
    };
  }

  /** Captured tables with their schema, plus the heartbeat and signal tables. */
  buildTableConfiguration(): ConnectorProperties {
    const tablesWithSchema = (this.serviceConfig.tables ?? []).map((table) => `${this.schema}.${table}`);
    const systemTables = [`${this.schema}.${HEARTBEAT_TABLE}`, this.getSignalTableName()];
    return {
      'table.include.list': [...tablesWithSchema, ...systemTables].join(','),
      'replica.identity.autoset.values': tablesWithSchema.map((table) => `${table}:FULL`).join(','),
    };
  }

  buildKafkaConnectionConfiguration(): ConnectorProperties {
    return {
      'kafka.bootstrap.servers': this.credentials.kafka_url as string,
      ...this.authStrategy.buildConfig(this.credentials, 'producer.override'),
      ...this.buildProducerPerformanceConfig(),
    };
  }

  /** Producer overrides that raise throughput during snapshots and WAL bursts (production profile only). */
  buildProducerPerformanceConfig(): ConnectorProperties {
    if (isCpuOptimized()) {
      return {};
    }
    return {
      'producer.override.linger.ms': '5',
      'producer.override.batch.size': '131072',
    };
  }

  buildPerformanceConfiguration(): ConnectorProperties {
    const snapshotMode = this.serviceConfig.snapshot_mode || DEFAULT_SNAPSHOT_MODE;
    const heartbeatQuery = `UPDATE ${this.schema}.${HEARTBEAT_TABLE} SET last_heartbeat = CURRENT_TIMESTAMP WHERE id = 1`;
    const heartbeatPrefix = `${this.projectName}.heartbeat.${this.serviceName}`;
    let baseConfig: ConnectorProperties;

    if (isCpuOptimized()) {
      logger.info(`Using CPU-optimized performance settings for local development (service: ${this.serviceName})`);
      baseConfig = {
        'snapshot.mode': snapshotMode,
        'snapshot.locking.mode': 'shared',
        'snapshot.fetch.size': '1024',
        'snapshot.max.threads': '1',
        // Replication-slot (re)connection must outlive a database outage of any length.
        'slot.max.retries': MAX_INT_32,
        'slot.retry.delay.ms': '20000',
        'max.queue.size': '4096',
        'max.batch.size': '512',
        'poll.interval.ms': '100',
        'heartbeat.interval.ms': '30000',
        'status.update.interval.ms': '30000',
        'slot.drop.on.stop': 'false',
        'query.fetch.size': '2048',
        'connect.timeout.ms': '45000',
        'heartbeat.topics.prefix': heartbeatPrefix,
        'heartbeat.action.query': heartbeatQuery,
        'database.keepalive': 'true',
        'database.tcpKeepAlive': 'true',
      };
    } else {
      logger.info(`Using production-optimized performance settings (service: ${this.serviceName})`);
      // - snapshot.locking.mode none: does not block writes, relies on MVCC and the WAL
      // - larger fetch sizes and 4 snapshot threads for large tables
      // - larger queue / batch sizes for faster catch-up during WAL bursts
      baseConfig = {
        'snapshot.mode': snapshotMode,
        'snapshot.locking.mode': 'none',
        'snapshot.fetch.size': '10000',
        'snapshot.max.threads': '4',
        'slot.max.retries': MAX_INT_32,
        'slot.retry.delay.ms': '15000',
        'max.queue.size': '8192',
        'max.batch.size': '2048',
        'poll.interval.ms': '100',
        'heartbeat.interval.ms': '10000',
        'status.update.interval.ms': '10000',
        'slot.drop.on.stop': 'false',
        'query.fetch.size': '10000',
        'connect.timeout.ms': '30000',
        'heartbeat.topics.prefix': heartbeatPrefix,
        'heartbeat.action.query': heartbeatQuery,
        'database.keepalive': 'true',
        'database.tcpKeepAlive': 'true',
      };
    }
    return this.applyServiceOverrides(baseConfig);
  }

  applyServiceOverrides(config: ConnectorProperties): ConnectorProperties {
    for (const { key, target } of SERVICE_OVERRIDES) {
      const value = this.serviceConfig[key];
      if (value) {
        config[target] = String(value);
      }
    }
    return config;
  }

  buildEnumConfiguration(): ConnectorProperties {
    const enumColumns = this.getEnumColumnsForService();
    return enumColumns ? { 'column.propagate.source.type': enumColumns } : {};
  }

  getEnumColumnsForService(): string {
    const enumColumnsByTable = this.serviceConfig.enum_columns;
    if (!enumColumnsByTable || typeof enumColumnsByTable !== 'object') {
      return '';
    }
    const enumColumns: string[] = [];
    for (const [tableName, columns] of Object.entries(enumColumnsByTable)) {
      if (Array.isArray(columns)) {
        for (const enumColumn of columns) {
          enumColumns.push(`${this.schema}.${tableName}.${enumColumn}`);
        }
      }
    }
    return enumColumns.join(',');
  }

  /**
   * Debezium matches each `column.exclude.list` entry as an anchored regular expression against the
   * fully-qualified `schema.table.column`, so an entry without its schema excludes nothing. The schema
   * differs per deployment, hence it is added here.
   */
  buildColumnExcludeList(): string {
    return parseColumnExcludeList(this.serviceConfig.column_exclude_list)
      .map((column) => `${this.schema}.${column}`)
      .join(',');
  }

  getTopicPrefix(): string {
    return this.serviceConfig.topic_prefix || `dbz.${this.projectName}`;
  }

  getSlotName(): string {
    return this.serviceConfig.slot_name || `dbz_slot_${this.projectName}_${this.serviceName}_all`;
  }

  getPublicationName(): string {
    return this.serviceConfig.publication_name || `dbz_publication_${this.projectName}_${this.serviceName}_all`;
  }

  getDatabaseServerName(): string {
    return this.serviceConfig.database_server_name || `${this.projectName}_${this.serviceName}_events`;
  }

  getSignalTableName(): string {
    return `${this.schema}.${SIGNAL_TABLE_PREFIX}${this.serviceName}`;
  }

  /** Ad-hoc snapshots through the per-service signal table (see `DatabaseSnapshotSignaler`). */
  buildSignalingConfiguration(): ConnectorProperties {
    return {
      'signal.enabled.channels': 'source',
      'signal.data.collection': this.getSignalTableName(),
      'signal.kafka.topic': `${this.getTopicPrefix()}.signal`,
      'signal.kafka.bootstrap.servers': this.credentials.kafka_url || 'localhost:9092',
    };
  }

  build(): ConnectorDefinition {
    const definition: ConnectorDefinition = {
      name: this.generateSourceName(),
      config: {
        'connector.class': 'io.debezium.connector.postgresql.PostgresConnector',
        'tasks.max': '1',

        ...this.buildDatabaseConnection(),
        ...this.buildKafkaConnectionConfiguration(),
        ...this.buildTableConfiguration(),
        ...this.buildEnumConfiguration(),
        ...this.buildPerformanceConfiguration(),
        ...this.buildSignalingConfiguration(),

        'plugin.name': 'pgoutput',
        'slot.name': this.getSlotName(),
        'publication.name': this.getPublicationName(),
        'publication.autocreate.mode': 'filtered',

        'database.server.name': this.getDatabaseServerName(),
        'topic.prefix': this.getTopicPrefix(),

        // Topics are auto-created compacted: a CDC topic holds the latest state of each row.
        'topic.creation.enable': 'true',
        'topic.creation.default.replication.factor': '-1',
        'topic.creation.default.partitions': '1',
        'topic.creation.default.cleanup.policy': 'compact',

        'key.converter': 'org.apache.kafka.connect.json.JsonConverter',
        'key.converter.schemas.enable': 'true',
        'value.converter': 'org.apache.kafka.connect.json.JsonConverter',
        'value.converter.schemas.enable': 'true',

        'decimal.handling.mode': 'double',
        'time.precision.mode': 'connect',
        'binary.handling.mode': 'base64',
        'bigint.unsigned.handling.mode': 'long',
        'hstore.handling.mode': 'json',
        'interval.handling.mode': 'string',

        'include.unknown.datatypes': 'false',
        'tombstones.on.delete': 'true',
        'replica.identity.autoset.mode': 'tables',
        'include.schema.changes': 'false',
        'sanitize.field.names': 'true',

        // Unlimited internal restarts on retriable failures (connection loss, slot temporarily
        // unavailable). Set explicitly: the image default may be bounded.
        'errors.max.retries': RETRY_NO_LIMIT,
        // After a retriable failure Debezium restarts the task, which reconnects in start(). A short
        // wait often reconnects while the database is still down, and that start() failure is NOT
        // retriable. 60s lets a short database restart finish first so CDC self-heals.
        'retriable.restart.connector.wait.ms': '60000',
        'errors.tolerance': 'all',
        'errors.log.enable': 'true',
        'errors.log.include.messages': 'true',
        'provide.transaction.metadata': 'true',
        'flush.lsn.source': 'true',

        'event.processing.failure.handling.mode': 'warn',
      },
    };

    this.addOptionalConfigurations(definition);
    logger.debug('Generated source connector config for %s', this.serviceName);
    return definition;
  }

  /** Column exclusions and `custom_connector_properties` (which win over everything above). */
  addOptionalConfigurations(definition: ConnectorDefinition): void {
    const columnExcludeList = this.buildColumnExcludeList();
    if (columnExcludeList) {
      definition.config['column.exclude.list'] = columnExcludeList;
    }
    const customProperties = this.serviceConfig.custom_connector_properties;
    if (customProperties) {
      for (const [key, value] of Object.entries(customProperties)) {
        definition.config[key] = String(value);
      }
    }
  }
}
