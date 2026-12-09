import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { DEFAULT_DATABASE_SCHEMA, SIGNAL_TABLE_PREFIX, resolveCliDatabaseEndpoint } from '../config/constants.js';
import { logger } from '../logger/logger.js';
import type { ConnectorDetails, ConnectorProperties } from '../types.js';

const SQL_IDENTIFIER = /^[a-zA-Z0-9_]+$/;
const EXECUTE_SNAPSHOT = 'execute-snapshot';
const DEFAULT_POSTGRES_PORT = 5432;

export interface SignalStatement {
  text: string;
  values: string[];
}

export interface SnapshotNeed {
  needed: boolean;
  reason?: string;
  newColumns?: string[];
}

/** Minimal client surface the signaler needs; lets tests inject a fake. */
export interface SignalDatabaseClient {
  connect(): Promise<unknown>;
  query(statement: SignalStatement): Promise<unknown>;
  end(): Promise<unknown>;
}

export type SignalClientFactory = (config: pg.ClientConfig) => SignalDatabaseClient;

const replicatedColumnsOf = (config: ConnectorProperties | null | undefined): string | undefined =>
  config?.['fields.whitelist'] || config?.['transforms.filterColumns.include'];

const defaultClientFactory: SignalClientFactory = (config) => new pg.Client(config);

/** `DB_SSL=true` (or `DB_CONNECTION_WITH_NO_SSL=false`) connects over TLS without verifying the certificate. */
const isSslRequested = (): boolean =>
  process.env.DB_SSL === 'true' || process.env.DB_CONNECTION_WITH_NO_SSL === 'false';

/**
 * Triggers Debezium ad-hoc (incremental) snapshots by inserting an `execute-snapshot` row into the
 * service's signal table `<schema>.debezium_signal_<service>`. The database is reached with the
 * credentials of the service's source connector, as registered on Kafka Connect.
 */
export class DatabaseSnapshotSignaler {
  constructor(private readonly clientFactory: SignalClientFactory = defaultClientFactory) {}

  /** @returns The id of the inserted signal. */
  async sendSnapshotSignal(
    service: string,
    tables: string[] = [],
    sourceConnector: Pick<ConnectorDetails, 'config'> | null = null,
    schema: string = DEFAULT_DATABASE_SCHEMA,
  ): Promise<string> {
    const signalId = randomUUID();
    const dbConfig = this.getDatabaseConfigFromSource(sourceConnector);
    if (!dbConfig) {
      throw new Error(`No database configuration found for service: ${service}`);
    }

    logger.info(`📤 Executing snapshot signal for ${service}:`);
    logger.info(`   Signal ID: ${signalId}`);
    logger.info(`   Tables: ${tables.join(', ')}`);
    logger.info(`   SSL: ${dbConfig.ssl ? 'enabled' : 'disabled'}`);

    const client = this.clientFactory(dbConfig);
    try {
      await client.connect();
      logger.debug(`Connected to database: ${dbConfig.database}`);
      await client.query(this.createSignalSQL(service, signalId, tables, schema));
      logger.info(`✅ Snapshot signal inserted successfully into ${service} database`);
      logger.info(`📸 Signal ID: ${signalId} - Debezium should process this snapshot signal now`);
      return signalId;
    } catch (error) {
      logger.error(`❌ Failed to insert snapshot signal: ${(error as Error).message}`);
      throw error;
    } finally {
      await client.end();
    }
  }

  createSignalSQL(
    service: string,
    signalId: string,
    tables: string[],
    schema: string = DEFAULT_DATABASE_SCHEMA,
  ): SignalStatement {
    const signalTable = `${SIGNAL_TABLE_PREFIX}${service}`;
    if (!SQL_IDENTIFIER.test(signalTable)) {
      throw new Error(`Invalid signal table name: ${signalTable}`);
    }
    if (!SQL_IDENTIFIER.test(schema)) {
      throw new Error('Invalid schema name');
    }
    // Debezium expects only the data-collections field in the data payload.
    const signalData = { 'data-collections': tables.map((table) => `${schema}.${table}`) };
    return {
      text: `INSERT INTO ${schema}.${signalTable} (id, type, data) VALUES ($1, $2, $3);`,
      values: [signalId, EXECUTE_SNAPSHOT, JSON.stringify(signalData)],
    };
  }

  /** Connection settings of a registered Debezium source connector. */
  getDatabaseConfigFromSource(sourceConnector: Pick<ConnectorDetails, 'config'> | null): pg.ClientConfig | undefined {
    const config: ConnectorProperties | null | undefined = sourceConnector?.config;
    if (!config) {
      return undefined;
    }
    const endpoint = resolveCliDatabaseEndpoint(config['database.hostname'], config['database.port']);
    const dbConfig: pg.ClientConfig = {
      host: endpoint.host,
      port: parseInt(String(endpoint.port), 10) || DEFAULT_POSTGRES_PORT,
      database: config['database.dbname'],
      user: config['database.user'],
      password: config['database.password'],
    };
    if (isSslRequested()) {
      dbConfig.ssl = { rejectUnauthorized: false };
    }
    return dbConfig;
  }

  /**
   * A sink needs a snapshot when its configuration adds replicated columns: `fields.whitelist` on the
   * Confluent sink, the `filterColumns` transform on any sink.
   */
  isSnapshotNeeded(
    existingConfig: ConnectorProperties | null | undefined,
    expectedConfig: ConnectorProperties | null | undefined,
  ): SnapshotNeed {
    const existingColumns = this.parseColumns(replicatedColumnsOf(existingConfig));
    const expectedColumns = this.parseColumns(replicatedColumnsOf(expectedConfig));
    if (expectedColumns.length > existingColumns.length) {
      const newColumns = expectedColumns.filter((col) => !existingColumns.includes(col));
      if (newColumns.length > 0) {
        return { needed: true, reason: `New columns added: ${newColumns.join(', ')}`, newColumns };
      }
    }
    return { needed: false };
  }

  parseColumns(whitelist: string | undefined): string[] {
    if (!whitelist || typeof whitelist !== 'string') {
      return [];
    }
    return whitelist
      .split(',')
      .map((col) => col.trim())
      .filter((col) => col.length > 0);
  }
}
