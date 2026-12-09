import { DEFAULT_DATABASE_SCHEMA } from '../config/constants.js';
import { isLocalEnvironment } from '../environment/environment-detector.js';
import { logger } from '../logger/logger.js';
import { SecretProviderFactory } from '../secrets/secret-provider-factory.js';
import type { SecretProvider, SecretValue } from '../secrets/secret-provider.js';
import type { ApplicationCredentials, Credentials, DatabaseCredential } from '../types.js';

/** `SECRET_PROVIDER=env`: read everything from flat environment variables. */
const SECRET_PROVIDER_ENV = 'env';
const DB_CONFIG_PREFIX = 'DB_CONFIG';
const DEFAULT_SERVICE_KEY_SUFFIX = '_service';

/**
 * Fallbacks used where nothing configures a value. They only apply to a local environment
 * (`NODE_ENV=local`, the default) or to the flat-environment mode; a deployed environment that reads
 * a secret provider gets no database fallback, so a missing secret fails loudly instead of silently
 * pointing at a local database.
 */
export interface CredentialDefaults {
  /** `PROJECT_NAME` fallback; prefixes every connector, slot, publication and topic name. */
  projectName: string;
  dbHost: string;
  dbUser: string;
  dbPassword: string;
  kafkaConnectUrl: string;
  kafkaUrl: string;
  /** Suffix turning `DB_CONFIG_<NAME>` into the logical database key `<name><suffix>`. */
  serviceKeySuffix: string;
}

export const DEFAULT_CREDENTIAL_DEFAULTS: CredentialDefaults = {
  projectName: 'app',
  dbHost: 'localhost',
  dbUser: 'postgres',
  dbPassword: 'postgres',
  kafkaConnectUrl: 'http://localhost:8083',
  kafkaUrl: 'localhost:9092',
  serviceKeySuffix: DEFAULT_SERVICE_KEY_SUFFIX,
};

interface DbConfigEntry {
  envKey: string;
  db_name: string;
  schema?: string;
  master_path?: string;
}

const isRecord = (value: SecretValue | unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

const str = (value: unknown): string | undefined => (value === undefined || value === null ? undefined : String(value));

/**
 * Maps a database secret `{ HOST, PORT, USER_NAME | username, PASSWORD | password, SCHEMA, DB_NAME }`
 * to the internal credential format.
 */
export const mapDbSecret = (secret: SecretValue): DatabaseCredential => {
  const value = isRecord(secret) ? secret : {};
  return {
    db_host: str(value.HOST),
    db_port: str(value.PORT),
    db_user: str(value.USER_NAME || value.username),
    db_pass: str(value.PASSWORD || value.password),
    db_schema: str(value.SCHEMA) || DEFAULT_DATABASE_SCHEMA,
    db_name: str(value.DB_NAME),
  };
};

/**
 * `DB_CONFIG_<NAME>` variables holding JSON `{ "db_name": "...", "schema": "...", "master_path": "..." }`.
 * Variables whose name contains `SECRET` or `ENV` (e.g. `DB_CONFIG_SECRET_PREFIX`) and values that are
 * not JSON objects with `db_name` are ignored.
 */
export const readDbConfigEntries = (env: NodeJS.ProcessEnv = process.env): DbConfigEntry[] => {
  const entries: DbConfigEntry[] = [];
  for (const [envKey, value] of Object.entries(env)) {
    if (!envKey.startsWith(DB_CONFIG_PREFIX) || envKey.includes('SECRET') || envKey.includes('ENV') || !value) {
      continue;
    }
    try {
      const parsed: unknown = JSON.parse(value);
      if (isRecord(parsed) && parsed.db_name) {
        entries.push({
          envKey,
          db_name: String(parsed.db_name),
          schema: str(parsed.schema),
          master_path: str(parsed.master_path),
        });
      }
    } catch (error) {
      logger.debug('Skipping non-JSON DB_CONFIG entry %s: %s', envKey, (error as Error).message);
    }
  }
  return entries;
};

/**
 * Loads application and database credentials.
 *
 * Strategy:
 * - `NODE_ENV=local` without `SECRET_PROVIDER`, or `SECRET_PROVIDER=env` → flat environment variables;
 * - `SECRET_PROVIDER=<name>` → that secret provider (aws, vault, kubernetes, conjur, cyberark, or a
 *   provider registered with `SecretProviderFactory.register`);
 * - any other environment without `SECRET_PROVIDER` → AWS Secrets Manager.
 *
 * Loading happens in two steps because the configuration files are templates: application settings
 * first (they render the configuration), then the credentials of the databases the rendered
 * configuration names.
 */
export class CredentialManager {
  private readonly defaults: CredentialDefaults;
  private provider: SecretProvider | null = null;

  constructor(defaults: Partial<CredentialDefaults> = {}) {
    this.defaults = { ...DEFAULT_CREDENTIAL_DEFAULTS, ...defaults };
  }

  /** Whether credentials come from flat environment variables rather than a secret provider. */
  usesEnvironment(): boolean {
    const providerName = process.env.SECRET_PROVIDER;
    return (isLocalEnvironment() && !providerName) || providerName === SECRET_PROVIDER_ENV;
  }

  /** Both steps at once, for the databases given (secret providers only; env mode reads `DB_CONFIG_*`). */
  async load(databaseNames: string[] = []): Promise<Credentials> {
    const application = await this.loadApplicationCredentials();
    const databases = await this.loadDatabaseCredentials(databaseNames);
    return { application, databases };
  }

  async loadApplicationCredentials(): Promise<ApplicationCredentials> {
    if (this.usesEnvironment()) {
      logger.info(
        process.env.SECRET_PROVIDER === SECRET_PROVIDER_ENV
          ? 'Loading credentials from environment variables (SECRET_PROVIDER=env)'
          : 'Loading credentials from environment variables (local mode)',
      );
      return this.applicationFromEnv();
    }
    logger.info(
      process.env.SECRET_PROVIDER
        ? `Loading credentials from secret provider: ${process.env.SECRET_PROVIDER}`
        : 'Loading credentials from AWS Secrets Manager (no SECRET_PROVIDER set)',
    );
    return this.applicationFromSecretProvider();
  }

  /**
   * @param databaseNames - Logical database names (`db_name` of the configuration). Used with a secret
   *   provider, which is asked for `${DB_CONFIG_SECRET_PREFIX}/<name>`; `DB_CONFIG_DATABASES`
   *   (comma-separated) adds names. Ignored in env mode, where `DB_CONFIG_*` lists the databases.
   */
  async loadDatabaseCredentials(databaseNames: string[] = []): Promise<Record<string, DatabaseCredential>> {
    return this.usesEnvironment() ? this.databasesFromEnv() : this.databasesFromSecretProvider(databaseNames);
  }

  private get debeziumUser(): string {
    return process.env.DEBEZIUM_DB_USERNAME || process.env.DB_USERNAME || this.defaults.dbUser;
  }

  private get debeziumPassword(): string {
    return process.env.DEBEZIUM_DB_PASSWORD || process.env.DB_PASSWORD || this.defaults.dbPassword;
  }

  private get envDbHost(): string {
    return process.env.DB_HOST || process.env.BASE_DB_HOST || this.defaults.dbHost;
  }

  private applicationFromEnv(): ApplicationCredentials {
    const env = process.env;
    return {
      project_name: env.PROJECT_NAME || this.defaults.projectName,
      kafka_connect_url: env.KAFKA_CONNECT_URL || this.defaults.kafkaConnectUrl,
      base_db_host: this.envDbHost,
      base_db_port: env.DB_PORT || env.BASE_DB_PORT || '5432',
      // Debezium needs a user with REPLICATION privileges, which may differ from the application's.
      base_db_username: this.debeziumUser,
      base_db_password: this.debeziumPassword,
      kafka_url: env.KAFKA_URL || this.defaults.kafkaUrl,
      aws_msk_username: env.KAFKA_SASL_USERNAME || env.AWS_MSK_USERNAME || '',
      aws_msk_password: env.KAFKA_SASL_PASSWORD || env.AWS_MSK_PASSWORD || '',
      enable_kafka_sasl: env.ENABLE_KAFKA_SASL || 'false',
      kafka_sasl_mechanism: env.KAFKA_SASL_MECHANISM || '',
      kafka_security_protocol: env.KAFKA_SECURITY_PROTOCOL || '',
      // TLS stores pass through only when set, so they never alter a configuration that does not use them.
      ...definedOnly({
        kafka_ssl_truststore_location: env.KAFKA_SSL_TRUSTSTORE_LOCATION,
        kafka_ssl_truststore_password: env.KAFKA_SSL_TRUSTSTORE_PASSWORD,
        kafka_ssl_keystore_location: env.KAFKA_SSL_KEYSTORE_LOCATION,
        kafka_ssl_keystore_password: env.KAFKA_SSL_KEYSTORE_PASSWORD,
        kafka_ssl_key_password: env.KAFKA_SSL_KEY_PASSWORD,
        kafka_ssl_endpoint_identification_algorithm: env.KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM,
      }),
    };
  }

  /**
   * Two passes: entries keyed by physical `db_name` first, then by the logical key derived from the
   * variable name (`DB_CONFIG_ORDERS` → `orders_service`), which wins. The logical key lets several
   * services share one physical database (one schema each).
   */
  private databasesFromEnv(): Record<string, DatabaseCredential> {
    const entriesByDbName: Record<string, DatabaseCredential> = {};
    const entriesByServiceKey: Record<string, DatabaseCredential> = {};
    for (const entry of readDbConfigEntries()) {
      const credential: DatabaseCredential = {
        db_host: this.envDbHost,
        db_user: this.debeziumUser,
        db_pass: this.debeziumPassword,
        db_port: process.env.DB_PORT || '5432',
        db_name: entry.db_name,
        db_schema: entry.schema || process.env.DB_SCHEMA || DEFAULT_DATABASE_SCHEMA,
      };
      entriesByDbName[entry.db_name] = credential;
      const suffix = entry.envKey.replace(/^DB_CONFIG_/, '').toLowerCase();
      entriesByServiceKey[`${suffix}${this.defaults.serviceKeySuffix}`] = credential;
    }
    return { ...entriesByDbName, ...entriesByServiceKey };
  }

  private async getProvider(): Promise<SecretProvider> {
    if (!this.provider) {
      this.provider = await SecretProviderFactory.create();
    }
    return this.provider;
  }

  private async applicationFromSecretProvider(): Promise<ApplicationCredentials> {
    const env = process.env;
    const isLocal = isLocalEnvironment();
    const provider = await this.getProvider();

    let kafkaCreds: Record<string, unknown> = {};
    if (env.KAFKA_CONNECT_SECRET) {
      const secret = await provider.getSecret(env.KAFKA_CONNECT_SECRET);
      kafkaCreds = isRecord(secret) ? secret : {};
      logger.info('Loaded Kafka credentials from secret: %s', env.KAFKA_CONNECT_SECRET);
    }
    const fromSecret = (key: string): string | undefined => str(kafkaCreds[key]) || undefined;
    const localOr = (value: string): string => (isLocal ? value : '');

    return {
      project_name: env.PROJECT_NAME || this.defaults.projectName,
      kafka_connect_url:
        fromSecret('kafka_connect_url') || env.KAFKA_CONNECT_URL || localOr(this.defaults.kafkaConnectUrl),
      base_db_host: fromSecret('base_db_host') || env.DB_HOST || env.BASE_DB_HOST || localOr(this.defaults.dbHost),
      base_db_port: fromSecret('base_db_port') || env.DB_PORT || env.BASE_DB_PORT || '5432',
      base_db_username: fromSecret('base_db_username') || env.DB_USERNAME || localOr(this.defaults.dbUser),
      base_db_password: fromSecret('base_db_password') || env.DB_PASSWORD || localOr(this.defaults.dbPassword),
      kafka_url: fromSecret('kafka_url') || env.KAFKA_URL || localOr(this.defaults.kafkaUrl),
      aws_msk_username: fromSecret('username') || env.KAFKA_SASL_USERNAME || env.AWS_MSK_USERNAME || '',
      aws_msk_password: fromSecret('password') || env.KAFKA_SASL_PASSWORD || env.AWS_MSK_PASSWORD || '',
      enable_kafka_sasl: env.ENABLE_KAFKA_SASL || fromSecret('enable_kafka_sasl') || (isLocal ? 'false' : 'true'),
      kafka_sasl_mechanism:
        env.KAFKA_SASL_MECHANISM || fromSecret('kafka_sasl_mechanism') || (isLocal ? '' : 'SCRAM-SHA-512'),
      kafka_security_protocol:
        env.KAFKA_SECURITY_PROTOCOL || fromSecret('kafka_security_protocol') || (isLocal ? '' : 'SASL_SSL'),
      kafka_ssl_truststore_location: env.KAFKA_SSL_TRUSTSTORE_LOCATION,
      kafka_ssl_truststore_password: env.KAFKA_SSL_TRUSTSTORE_PASSWORD,
      kafka_ssl_keystore_location: env.KAFKA_SSL_KEYSTORE_LOCATION,
      kafka_ssl_keystore_password: env.KAFKA_SSL_KEYSTORE_PASSWORD,
      kafka_ssl_key_password: env.KAFKA_SSL_KEY_PASSWORD,
      kafka_ssl_endpoint_identification_algorithm: env.KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM || 'https',
      db_ssl: env.DB_SSL,
      db_ssl_reject_unauthorized: env.DB_SSL_REJECT_UNAUTHORIZED,
      node_tls_reject_unauthorized: env.NODE_TLS_REJECT_UNAUTHORIZED,
      db_connection_with_no_ssl: env.DB_CONNECTION_WITH_NO_SSL,
    };
  }

  /**
   * Reads `${DB_CONFIG_SECRET_PREFIX}/<name>` for every database. A `master_path` in the matching
   * `DB_CONFIG_*` entry points at a second secret whose `username` / `password` replace the service
   * user (source connectors need a user with replication privileges). A database whose secret cannot
   * be read is skipped with a warning.
   */
  private async databasesFromSecretProvider(databaseNames: string[]): Promise<Record<string, DatabaseCredential>> {
    const prefix = process.env.DB_CONFIG_SECRET_PREFIX;
    if (!prefix) {
      return {};
    }
    const provider = await this.getProvider();
    const masterPaths = new Map(readDbConfigEntries().map((entry) => [entry.db_name, entry.master_path]));
    const extraNames = (process.env.DB_CONFIG_DATABASES || '')
      .split(',')
      .map((name) => name.trim())
      .filter(Boolean);
    const names = [...new Set([...databaseNames, ...extraNames])];
    const databases: Record<string, DatabaseCredential> = {};

    await Promise.all(
      names.map(async (dbName) => {
        try {
          const mapped = mapDbSecret(await provider.getSecret(`${prefix}/${dbName}`));
          await this.applyMasterCredentials(provider, dbName, mapped, masterPaths.get(dbName));
          databases[dbName] = mapped;
          logger.debug('Loaded DB credentials for %s', dbName);
        } catch (error) {
          logger.warn('Failed to load DB credentials for %s: %s', dbName, (error as Error).message);
        }
      }),
    );
    return databases;
  }

  private async applyMasterCredentials(
    provider: SecretProvider,
    dbName: string,
    mapped: DatabaseCredential,
    masterPath: string | undefined,
  ): Promise<void> {
    if (!masterPath) return;
    try {
      const masterSecret = await provider.getSecret(masterPath);
      if (isRecord(masterSecret)) {
        if (masterSecret.username) mapped.db_user = String(masterSecret.username);
        if (masterSecret.password) mapped.db_pass = String(masterSecret.password);
      }
      logger.debug('Using master credentials for %s (replication user)', dbName);
    } catch (error) {
      logger.warn(
        'Failed to load master credentials for %s: %s — using service user',
        dbName,
        (error as Error).message,
      );
    }
  }
}

const definedOnly = (values: Record<string, string | undefined>): Record<string, string> =>
  Object.fromEntries(Object.entries(values).filter(([, value]) => value !== undefined && value !== '')) as Record<
    string,
    string
  >;
