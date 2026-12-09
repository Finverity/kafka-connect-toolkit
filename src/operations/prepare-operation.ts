import pg from 'pg';
import { HEARTBEAT_TABLE, SIGNAL_TABLE_PREFIX, resolveCliDatabaseEndpoint } from '../config/constants.js';
import { resolveServiceSchema } from '../config/resolve-service-schema.js';
import { logger } from '../logger/logger.js';
import type { Credentials, ServiceConfig } from '../types.js';
import { Operation, messageOf, type OperationContext, type OperationResult } from './operation.js';

const SQL_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;
const DEFAULT_POSTGRES_PORT = 5432;
const LOGICAL_WAL_LEVEL = 'logical';

/** Minimal client surface; lets tests inject a fake. */
export interface PrepareDatabaseClient {
  connect(): Promise<unknown>;
  query(sql: string): Promise<{ rows: Array<Record<string, unknown>> }>;
  end(): Promise<unknown>;
}

export type PrepareClientFactory = (config: pg.ClientConfig) => PrepareDatabaseClient;

const defaultClientFactory: PrepareClientFactory = (config) =>
  new pg.Client(config) as unknown as PrepareDatabaseClient;

const assertIdentifier = (value: string, what: string): string => {
  if (!SQL_IDENTIFIER.test(value)) {
    throw new Error(`Invalid ${what}: ${value}`);
  }
  return value;
};

/** The statements that make one captured database ready for its source connector. Idempotent. */
export const buildPrepareStatements = (schema: string, serviceName: string): string[] => {
  const qualifiedSchema = assertIdentifier(schema, 'schema name');
  const signalTable = assertIdentifier(`${SIGNAL_TABLE_PREFIX}${serviceName}`, 'signal table name');
  return [
    `CREATE TABLE IF NOT EXISTS ${qualifiedSchema}.${HEARTBEAT_TABLE} (id SERIAL PRIMARY KEY, last_heartbeat TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now())`,
    `INSERT INTO ${qualifiedSchema}.${HEARTBEAT_TABLE} (id, last_heartbeat) VALUES (1, now()) ON CONFLICT (id) DO NOTHING`,
    `CREATE TABLE IF NOT EXISTS ${qualifiedSchema}.${signalTable} (id VARCHAR(42) PRIMARY KEY, type VARCHAR(32) NOT NULL, data TEXT NULL)`,
  ];
};

/**
 * Creates, in every captured database, the heartbeat table and the service's signal table the
 * source connector expects, and warns when `wal_level` is not `logical`. Safe to run repeatedly.
 */
export class PrepareOperation extends Operation {
  constructor(private readonly clientFactory: PrepareClientFactory = defaultClientFactory) {
    super();
  }

  async execute({ config, credentials, environment }: OperationContext): Promise<OperationResult> {
    const results: Record<string, { action: string; error?: string }> = {};
    for (const [serviceName, serviceConfig] of Object.entries(config.connectors)) {
      if (!serviceConfig.connector_name) {
        continue;
      }
      try {
        await this.prepareService(serviceName, serviceConfig, credentials);
        results[serviceName] = { action: 'prepared' };
      } catch (error) {
        logger.error({ err: error }, `Failed to prepare database of ${serviceName}: ${messageOf(error)}`);
        results[serviceName] = { action: 'failed', error: messageOf(error) };
      }
    }
    const failed = Object.values(results).filter((result) => result.action === 'failed').length;
    return { operation: 'prepare', results, failed, exitCode: failed > 0 ? 1 : 0, environment: environment.name };
  }

  private async prepareService(
    serviceName: string,
    serviceConfig: ServiceConfig,
    credentials: Credentials,
  ): Promise<void> {
    const schema = resolveServiceSchema(serviceConfig, credentials);
    const database = credentials.databases?.[serviceConfig.db_name]?.db_name || serviceConfig.db_name;
    const endpoint = resolveCliDatabaseEndpoint(serviceConfig.db_host, serviceConfig.db_port);
    const client = this.clientFactory({
      host: endpoint.host,
      port: Number(endpoint.port) || DEFAULT_POSTGRES_PORT,
      database,
      user: serviceConfig.db_user,
      password: serviceConfig.db_password,
      ...(process.env.DB_SSL === 'true'
        ? { ssl: { rejectUnauthorized: process.env.DB_SSL_REJECT_UNAUTHORIZED === 'true' } }
        : {}),
    });
    await client.connect();
    try {
      const walLevel = await client.query('SHOW wal_level');
      const level = walLevel.rows[0]?.wal_level;
      if (level !== LOGICAL_WAL_LEVEL) {
        logger.warn(
          `⚠️ ${serviceName}: wal_level is "${String(level)}" — Debezium needs "logical" (restart PostgreSQL after changing it)`,
        );
      }
      for (const statement of buildPrepareStatements(schema, serviceName)) {
        await client.query(statement);
      }
      logger.info(
        `✅ ${serviceName}: ${schema}.${HEARTBEAT_TABLE} and ${schema}.${SIGNAL_TABLE_PREFIX}${serviceName} ready in ${database}`,
      );
    } finally {
      await client.end();
    }
  }
}
