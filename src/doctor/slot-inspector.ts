import pg from 'pg';
import { logger } from '../logger/logger.js';
import { HEARTBEAT_TABLE, resolveCliDatabaseEndpoint } from '../config/constants.js';
import { PG_ERROR_CODE } from './doctor.consts.js';
import type {
  DoctorDbConfig,
  DropSlotResult,
  Heartbeat,
  SlotInspection,
  SlotInspectorPort,
  SlotRow,
} from './doctor.types.js';

const SQL_IDENTIFIER = /^[a-zA-Z0-9_]+$/;
const CONNECT_TIMEOUT_MS = 15_000;
const STATEMENT_TIMEOUT_MS = 30_000;
const SSL_UNSUPPORTED_MESSAGE = 'does not support SSL';
const APPLICATION_NAME = 'kafka-connect-doctor';

// pg_current_wal_lsn() is not allowed on a standby; use the replay position there.
const CURRENT_LSN_SQL = 'CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END';

const SLOT_QUERY_WITH_WAL_STATUS = `
  SELECT slot_name,
         active,
         wal_status,
         database,
         plugin,
         restart_lsn::text          AS restart_lsn,
         confirmed_flush_lsn::text  AS confirmed_flush_lsn,
         CASE
           WHEN confirmed_flush_lsn IS NULL THEN NULL
           ELSE pg_wal_lsn_diff(${CURRENT_LSN_SQL}, confirmed_flush_lsn)::bigint
         END                        AS lag_bytes
  FROM pg_replication_slots
  WHERE slot_name = $1
`;

// PostgreSQL < 13 has no wal_status column.
const SLOT_QUERY_LEGACY = `
  SELECT slot_name,
         active,
         NULL::text                 AS wal_status,
         database,
         plugin,
         restart_lsn::text          AS restart_lsn,
         confirmed_flush_lsn::text  AS confirmed_flush_lsn,
         CASE
           WHEN confirmed_flush_lsn IS NULL THEN NULL
           ELSE pg_wal_lsn_diff(${CURRENT_LSN_SQL}, confirmed_flush_lsn)::bigint
         END                        AS lag_bytes
  FROM pg_replication_slots
  WHERE slot_name = $1
`;

const SLOT_ACTIVE_QUERY = 'SELECT active FROM pg_replication_slots WHERE slot_name = $1';
const DROP_SLOT_QUERY = 'SELECT pg_drop_replication_slot($1)';
const MAX_SLOT_WAL_KEEP_SIZE_QUERY = "SELECT setting FROM pg_settings WHERE name = 'max_slot_wal_keep_size'";

/** The pg `ssl` option: false, or TLS options. */
export type DoctorSsl = false | { rejectUnauthorized: boolean };

export interface InspectorClientConfig {
  host?: string;
  port: number;
  database: string;
  user?: string;
  password?: string;
  ssl: DoctorSsl;
  connectionTimeoutMillis: number;
  statement_timeout: number;
  application_name: string;
}

export interface QueryResultLike {
  rows: Array<Record<string, unknown>>;
}

/** The pg client surface the inspector uses; tests inject a fake. */
export interface InspectorClient {
  connect(): Promise<unknown>;
  end(): Promise<unknown>;
  query(sql: string, params?: unknown[]): Promise<QueryResultLike>;
}

export type InspectorClientFactory = (config: InspectorClientConfig) => InspectorClient;

const defaultClientFactory: InspectorClientFactory = (clientConfig) =>
  new pg.Client(clientConfig) as unknown as InspectorClient;

const errorCodeOf = (error: unknown): unknown =>
  typeof error === 'object' && error !== null && 'code' in error ? (error as { code: unknown }).code : undefined;

const messageOf = (error: unknown): string | undefined =>
  error instanceof Error ? error.message : error === undefined || error === null ? undefined : String(error);

const assertIdentifier = (value: string, label: string): void => {
  if (!SQL_IDENTIFIER.test(value)) {
    throw new Error(`Invalid ${label}: ${value}`);
  }
};

const roundMinutes = (value: unknown): number | null => {
  const minutes = Number.parseFloat(String(value));
  return Number.isFinite(minutes) ? Math.round(minutes * 100) / 100 : null;
};

/**
 * Reads replication-slot and heartbeat state straight from PostgreSQL, the only
 * place where an invalidated slot is visible (Kafka Connect just reports a
 * FAILED task with a misleading "concurrent tx" warning).
 */
export class SlotInspector implements SlotInspectorPort {
  private readonly ssl: DoctorSsl;
  private readonly clientFactory: InspectorClientFactory;

  constructor({
    ssl = false,
    clientFactory = defaultClientFactory,
  }: { ssl?: DoctorSsl; clientFactory?: InspectorClientFactory } = {}) {
    this.ssl = ssl;
    this.clientFactory = clientFactory;
  }

  buildClientConfig(dbConfig: DoctorDbConfig, ssl: DoctorSsl): InspectorClientConfig {
    const endpoint = resolveCliDatabaseEndpoint(dbConfig.host, dbConfig.port);
    return {
      host: endpoint.host,
      port: Number(endpoint.port),
      database: dbConfig.database,
      user: dbConfig.user,
      password: dbConfig.password,
      ssl,
      connectionTimeoutMillis: CONNECT_TIMEOUT_MS,
      statement_timeout: STATEMENT_TIMEOUT_MS,
      application_name: APPLICATION_NAME,
    };
  }

  async connect(dbConfig: DoctorDbConfig): Promise<InspectorClient> {
    const client = this.clientFactory(this.buildClientConfig(dbConfig, this.ssl));
    try {
      await client.connect();
      return client;
    } catch (error) {
      if (this.ssl && String(messageOf(error)).includes(SSL_UNSUPPORTED_MESSAGE)) {
        logger.debug('Server %s does not support SSL, reconnecting without it', dbConfig.host);
        const plainClient = this.clientFactory(this.buildClientConfig(dbConfig, false));
        await plainClient.connect();
        return plainClient;
      }
      throw error;
    }
  }

  async withClient<T>(dbConfig: DoctorDbConfig, fn: (client: InspectorClient) => Promise<T>): Promise<T> {
    const client = await this.connect(dbConfig);
    try {
      return await fn(client);
    } finally {
      await client.end();
    }
  }

  async querySlot(client: InspectorClient, slotName: string): Promise<SlotRow | null> {
    try {
      const result = await client.query(SLOT_QUERY_WITH_WAL_STATUS, [slotName]);
      return (result.rows[0] as unknown as SlotRow | undefined) || null;
    } catch (error) {
      if (errorCodeOf(error) !== PG_ERROR_CODE.UNDEFINED_COLUMN) {
        throw error;
      }
      const result = await client.query(SLOT_QUERY_LEGACY, [slotName]);
      return (result.rows[0] as unknown as SlotRow | undefined) || null;
    }
  }

  async queryHeartbeat(client: InspectorClient, schema: string): Promise<Heartbeat> {
    const sql = `
      SELECT last_heartbeat,
             EXTRACT(EPOCH FROM (now() - last_heartbeat)) / 60 AS minutes_since_heartbeat
      FROM "${schema}".${HEARTBEAT_TABLE}
      WHERE id = 1
    `;
    try {
      const result = await client.query(sql);
      const row = result.rows[0];
      return {
        exists: true,
        lastHeartbeat: row?.last_heartbeat ?? null,
        minutesSinceHeartbeat: row ? roundMinutes(row.minutes_since_heartbeat) : null,
      };
    } catch (error) {
      if (errorCodeOf(error) === PG_ERROR_CODE.UNDEFINED_TABLE) {
        return { exists: false, lastHeartbeat: null, minutesSinceHeartbeat: null };
      }
      throw error;
    }
  }

  async queryMaxSlotWalKeepSize(client: InspectorClient): Promise<string | null> {
    try {
      const result = await client.query(MAX_SLOT_WAL_KEEP_SIZE_QUERY);
      const setting = result.rows[0]?.setting;
      return setting === undefined || setting === null ? null : String(setting);
    } catch (error) {
      logger.debug('max_slot_wal_keep_size not readable: %s', messageOf(error));
      return null;
    }
  }

  async inspect(
    dbConfig: DoctorDbConfig,
    { slotName, schema }: { slotName: string; schema: string },
  ): Promise<SlotInspection> {
    assertIdentifier(schema, 'schema');
    return this.withClient(dbConfig, async (client) => {
      const [slot, heartbeat, maxSlotWalKeepSize] = await Promise.all([
        this.querySlot(client, slotName),
        this.queryHeartbeat(client, schema),
        this.queryMaxSlotWalKeepSize(client),
      ]);
      return { slot, heartbeat, maxSlotWalKeepSize };
    });
  }

  /**
   * Drops a replication slot. Refuses when the slot is still active — dropping an
   * attached slot would kill a healthy connector. Must run against the database the
   * logical slot was created in, which is why the caller passes the service database.
   */
  async dropSlot(dbConfig: DoctorDbConfig, slotName: string): Promise<DropSlotResult> {
    return this.withClient(dbConfig, async (client) => {
      const current = await client.query(SLOT_ACTIVE_QUERY, [slotName]);
      const row = current.rows[0];
      if (!row) {
        logger.warn('Slot %s no longer exists in %s — nothing to drop', slotName, dbConfig.database);
        return { slotName, dropped: false, reason: 'missing' };
      }
      if (row.active) {
        throw new Error(`Refusing to drop replication slot ${slotName}: it is active`);
      }
      await client.query(DROP_SLOT_QUERY, [slotName]);
      logger.info('Dropped invalidated replication slot %s in %s', slotName, dbConfig.database);
      return { slotName, dropped: true };
    });
  }
}
