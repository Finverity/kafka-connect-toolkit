import { KafkaAuthStrategyFactory } from '../auth/kafka-auth-strategy-factory.js';
import { isSaslEnabled, type KafkaAuthStrategy } from '../auth/kafka-auth-strategy.js';
import { DEFAULT_DATABASE_SCHEMA, MAX_INT_32, RETRY_NO_LIMIT, isCpuOptimized } from '../config/constants.js';
import { resolveServiceSchema } from '../config/resolve-service-schema.js';
import { logger } from '../logger/logger.js';
import type {
  BuilderCredentials,
  BuiltSinkConnector,
  ConnectorProperties,
  DataShareConfig,
  ServiceConfig,
} from '../types.js';

interface DialectConfig {
  dialectName: string;
  buildUrl(host: string, port: string, dbName: string): string;
}

/** JDBC dialects the sink can target. Add an entry to support another database. */
const DIALECT_CONFIG: Record<string, DialectConfig> = {
  postgresql: {
    dialectName: 'PostgreSqlDatabaseDialect',
    buildUrl: (host, port, dbName) => `jdbc:postgresql://${host}:${port}/${dbName}?stringtype=unspecified`,
  },
};

const DEFAULT_DIALECT = 'postgresql';
const CONFLUENT_JDBC_SINK = 'io.confluent.connect.jdbc.JdbcSinkConnector';

/**
 * The JDBC sink connector class. Confluent images bundle `io.confluent.connect.jdbc.JdbcSinkConnector`
 * (the default), Debezium images `io.debezium.connector.jdbc.JdbcSinkConnector`.
 */
export const resolveJdbcSinkConnectorClass = (): string => process.env.JDBC_SINK_CONNECTOR_CLASS || CONFLUENT_JDBC_SINK;

/** Builds the JDBC sink connector of one `data_sharing` entry. */
export class SinkConfigBuilder {
  private readonly sourceConfig: ServiceConfig;
  private readonly authStrategy: KafkaAuthStrategy;

  constructor(
    private readonly projectName: string,
    private readonly sourceName: string,
    private readonly dataShare: DataShareConfig,
    private readonly allConnectors: Record<string, ServiceConfig>,
    private readonly credentials: BuilderCredentials = {},
  ) {
    const sourceConfig = allConnectors[sourceName];
    this.authStrategy = KafkaAuthStrategyFactory.create(credentials);
    if (!sourceConfig) {
      throw new Error(`Source service configuration not found: ${sourceName}`);
    }
    this.sourceConfig = sourceConfig;
  }

  /** `<project>-sink-<target table>-from-<source service>-to-<target service>`. */
  generateSinkConnectorName(): string {
    const cleanTableName = this.getTargetTableName().replace(/[^a-zA-Z0-9]/g, '-');
    return `${this.projectName}-sink-${cleanTableName}-from-${this.sourceName}-to-${this.dataShare.target_database}`;
  }

  resolveSourceSchema(): string {
    return resolveServiceSchema(this.sourceConfig, this.credentials);
  }

  resolveTargetSchema(): string {
    const targetDbConfig = this.allConnectors[this.dataShare.target_database];
    if (!targetDbConfig) return DEFAULT_DATABASE_SCHEMA;
    return resolveServiceSchema(targetDbConfig, this.credentials);
  }

  /**
   * `<topic_prefix>.<schema>.<table>` — the topic Debezium writes the source table to.
   * A deployment that changes the source schema changes the topic name, so its sinks
   * subscribe to a new topic (drain the old one first, or pin `topic_prefix`).
   */
  generateTopicName(): string {
    const topicRouting = this.sourceConfig.topic_prefix || `dbz.${this.projectName}`;
    return `${topicRouting}.${this.resolveSourceSchema()}.${this.dataShare.source_table}`;
  }

  generateDLQTopicName(): string {
    return `${this.generateSinkConnectorName()}-dlq`;
  }

  /** One consumer group per target database: `<project>.<target service>.sink`. */
  generateConsumerGroup(): string {
    const projectName = this.sourceConfig.topic_prefix
      ? this.sourceConfig.topic_prefix.split('.')[1]
      : this.projectName;
    return `${projectName}.${this.dataShare.target_database}.sink`;
  }

  /**
   * Key column of the upsert: `primary_key_field`, else the source's `table_primary_keys`,
   * else a usual key name found in `columns`, else the first column, else `id`.
   */
  determinePrimaryKeyField(): string {
    if (this.dataShare.primary_key_field) {
      return this.dataShare.primary_key_field;
    }
    const configuredKey = this.sourceConfig.table_primary_keys?.[this.dataShare.source_table];
    if (configuredKey) {
      return configuredKey;
    }
    const commonPKFields = ['id', 'uuid', 'primary_key', `${this.dataShare.source_table}_id`];
    const columns = this.dataShare.columns;
    if (columns?.length) {
      return commonPKFields.find((pkField) => columns.includes(pkField)) ?? columns[0];
    }
    return 'id';
  }

  /** Both property spellings are set so the same configuration works on the Confluent and the Debezium sink. */
  buildPrimaryKeyConfiguration(): ConnectorProperties {
    const primaryKeyField = this.determinePrimaryKeyField();
    if (!primaryKeyField) {
      return {
        'primary.key.mode': 'record_value',
        'primary.key.fields': '',
        'pk.mode': 'record_value',
        'pk.fields': '',
      };
    }
    return {
      'primary.key.mode': 'record_key',
      'primary.key.fields': primaryKeyField,
      'pk.mode': 'record_key',
      'pk.fields': primaryKeyField,
    };
  }

  getDialectConfig(): DialectConfig {
    const dialect = this.dataShare.target_dialect || DEFAULT_DIALECT;
    const config = DIALECT_CONFIG[dialect];
    if (!config) {
      throw new Error(`Unsupported database dialect: ${dialect}`);
    }
    return config;
  }

  buildDatabaseConnection(): ConnectorProperties {
    const targetDbConfig = this.allConnectors[this.dataShare.target_database];
    if (!targetDbConfig) {
      throw new Error(`Target database configuration not found: ${this.dataShare.target_database}`);
    }
    // Credentials may map the logical YAML db_name to another physical database.
    const targetDbName = targetDbConfig.db_name;
    const resolvedDbName = this.credentials?.databases?.[targetDbName]?.db_name || targetDbName;
    const dialectConfig = this.getDialectConfig();
    const connectionUrl = dialectConfig.buildUrl(
      String(targetDbConfig.db_host),
      String(targetDbConfig.db_port),
      resolvedDbName,
    );
    const cpuOptimized = isCpuOptimized();
    logger.info(
      cpuOptimized
        ? 'Using CPU-optimized database connection settings for local development'
        : 'Using production-optimized database connection settings',
    );

    return {
      'connection.url': connectionUrl,
      'connection.user': targetDbConfig.db_user as string,
      'connection.username': targetDbConfig.db_user as string,
      'connection.password': targetDbConfig.db_password as string,
      // A database outage must never permanently fail the task: the Confluent JDBC connection
      // provider throws a non-retriable ConnectException once `connection.attempts` is exhausted.
      // Reconnection blocks inside put() — safe only because `max.poll.interval.ms` is raised too.
      'connection.attempts': MAX_INT_32,
      'connection.backoff.ms': cpuOptimized ? '10000' : '5000',
      // Debezium JDBC sink counterparts of the retry settings above (ignored by the Confluent sink).
      'flush.max.retries': MAX_INT_32,
      'flush.retry.delay.ms': '10000',
      'connection.pool.min.size': '1',
      'connection.pool.max.size': cpuOptimized ? '5' : '10',
      'connection.pool.timeout.ms': cpuOptimized ? '60000' : '30000',
      'connection.pool.validation.timeout.ms': cpuOptimized ? '10000' : '5000',
      'dialect.name': dialectConfig.dialectName,
      'auto.create': 'false',
      'auto.evolve': 'false',
      'quote.sql.identifiers': 'always',
      'db.timezone': 'UTC',
    };
  }

  buildKafkaConnectionConfiguration(): ConnectorProperties {
    return {
      'confluent.topic.bootstrap.servers': this.credentials.kafka_url as string,
      ...this.buildAuthConfig(),
    };
  }

  buildAuthConfig(): ConnectorProperties {
    if (!isSaslEnabled(this.credentials)) {
      return {
        'confluent.topic.security.protocol': 'PLAINTEXT',
        'consumer.override.security.protocol': 'PLAINTEXT',
      };
    }
    return {
      ...this.authStrategy.buildConfig(this.credentials, 'confluent.topic'),
      ...this.authStrategy.buildConfig(this.credentials, 'consumer.override'),
      ...this.authStrategy.buildConfig(this.credentials, 'producer.override'),
    };
  }

  buildPerformanceConfiguration(): ConnectorProperties {
    if (isCpuOptimized()) {
      logger.info(
        `Using CPU-optimized performance settings for local development (sink: ${this.generateSinkConnectorName()})`,
      );
      return {
        'tasks.max': '2',
        'batch.size': '200',
        // Bounded on purpose: persistent statement-level failures (poison records) must eventually
        // reach the DLQ. Database outages do not burn this budget — they block in `connection.attempts`.
        'max.retries': '100',
        'retry.backoff.ms': '5000',
        'consumer.override.max.poll.records': '500',
        'consumer.override.fetch.max.wait.ms': '500',
        'consumer.override.fetch.min.bytes': '1024',
        'consumer.override.auto.offset.reset': 'earliest',
        'consumer.override.enable.auto.commit': 'false',
        'consumer.override.session.timeout.ms': '45000',
        'consumer.override.heartbeat.interval.ms': '15000',
        // Reconnection to a downed database blocks inside put(); a capped poll interval would evict the
        // consumer from the group mid-outage. Liveness is still covered by session.timeout.ms.
        'consumer.override.max.poll.interval.ms': MAX_INT_32,
        'confluent.topic.replication.factor': '1',
      };
    }

    logger.info(`Using production-optimized performance settings (sink: ${this.generateSinkConnectorName()})`);
    return {
      'tasks.max': '2',
      'batch.size': '50',
      'max.retries': '100',
      'retry.backoff.ms': '5000',
      'consumer.override.max.poll.records': '50',
      'consumer.override.fetch.max.wait.ms': '50',
      'consumer.override.fetch.min.bytes': '1',
      'consumer.override.auto.offset.reset': 'earliest',
      'consumer.override.enable.auto.commit': 'false',
      'consumer.override.session.timeout.ms': '30000',
      'consumer.override.heartbeat.interval.ms': '3000',
      'consumer.override.max.poll.interval.ms': MAX_INT_32,
      'confluent.topic.replication.factor': '1',
    };
  }

  buildErrorHandlingConfiguration(): ConnectorProperties {
    return {
      'errors.tolerance': 'all',
      'errors.log.enable': 'true',
      'errors.log.include.messages': 'true',
      'errors.deadletterqueue.topic.name': this.generateDLQTopicName(),
      'errors.deadletterqueue.topic.replication.factor': '1',
      'errors.deadletterqueue.context.headers.enable': 'true',
      'errors.deadletterqueue.topic.create': 'true',
      // Retry transient convert/transform failures forever; non-retriable bad records still go
      // straight to the DLQ via errors.tolerance=all.
      'errors.retry.timeout': RETRY_NO_LIMIT,
      'errors.retry.delay.max.ms': '60000',
      'errors.deadletterqueue.enable': 'true',
      'errors.production.mode': 'true',
      'errors.deadletterqueue.context.headers.prefix': 'dlq.context.',
      'errors.deadletterqueue.include.key': 'true',
      'errors.deadletterqueue.include.headers': 'true',
      'errors.deadletterqueue.include.value': 'true',
    };
  }

  /** Unwraps the Debezium `after` image and, when `columns` is set, keeps only those columns. */
  buildTransformConfiguration(): ConnectorProperties {
    const transforms = ['extractAfter'];
    const transformConfig: ConnectorProperties = {
      'transforms.extractAfter.type': 'org.apache.kafka.connect.transforms.ExtractField$Value',
      'transforms.extractAfter.field': 'after',
    };
    if (this.dataShare.columns?.length) {
      transforms.push('filterColumns');
      transformConfig['transforms.filterColumns.type'] = 'org.apache.kafka.connect.transforms.ReplaceField$Value';
      transformConfig['transforms.filterColumns.include'] = this.dataShare.columns.join(',');
    }
    transformConfig.transforms = transforms.join(',');
    return transformConfig;
  }

  validateConfiguration(): void {
    if (!this.dataShare.source_table) {
      throw new Error('source_table is required for sink connector');
    }
    if (!this.dataShare.target_database) {
      throw new Error('target_database is required for sink connector');
    }
    if (!this.allConnectors[this.dataShare.target_database]?.db_name) {
      throw new Error(`Invalid target database configuration: ${this.dataShare.target_database}`);
    }
  }

  getTargetTableName(): string {
    return this.dataShare.target_table || this.dataShare.source_table;
  }

  /** The sink definition, or a skipped entry with the reason when the configuration is invalid. */
  build(): BuiltSinkConnector {
    try {
      this.validateConfiguration();
      const connectorClass = resolveJdbcSinkConnectorClass();
      const targetTableName = this.getTargetTableName();
      const targetSchema = this.resolveTargetSchema();
      const qualifiedTableName =
        targetSchema !== DEFAULT_DATABASE_SCHEMA ? `"${targetSchema}"."${targetTableName}"` : targetTableName;

      const config: ConnectorProperties = {
        'connector.class': connectorClass,
        topics: this.generateTopicName(),
        'table.name.format': qualifiedTableName,
        'insert.mode': 'upsert',
        'delete.enabled': 'true',
        'schema.evolution': 'none',
        'key.converter': 'org.apache.kafka.connect.json.JsonConverter',
        'value.converter': 'org.apache.kafka.connect.json.JsonConverter',
        'key.converter.schemas.enable': 'true',
        'value.converter.schemas.enable': 'true',
        'db.timezone': 'UTC',
        'tombstones.on.delete': 'true',
        // `fields.whitelist` is Confluent-only; the Debezium sink may reject it. Column filtering
        // works on both through the ReplaceField transform of buildTransformConfiguration().
        ...(connectorClass.includes('confluent') && {
          'fields.whitelist': this.dataShare.columns?.join(',') || '',
        }),
        'consumer.override.group.id': this.generateConsumerGroup(),
        'consumer.override.isolation.level': 'read_committed',

        ...this.buildPrimaryKeyConfiguration(),
        ...this.buildDatabaseConnection(),
        ...this.buildPerformanceConfiguration(),
        ...this.buildKafkaConnectionConfiguration(),
        ...this.buildErrorHandlingConfiguration(),
        ...this.buildTransformConfiguration(),
      };
      return { name: this.generateSinkConnectorName(), config };
    } catch (error) {
      const reason = (error as Error).message;
      logger.error(`Failed to build sink connector config: ${reason}`);
      return { name: this.generateSinkConnectorName(), skip: true, reason };
    }
  }
}
