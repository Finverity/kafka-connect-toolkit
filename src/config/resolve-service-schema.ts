import { DEFAULT_DATABASE_SCHEMA } from './constants.js';
import type { DatabaseCredential, ServiceConfig } from '../types.js';

interface CredentialsWithDatabases {
  databases?: Record<string, DatabaseCredential>;
}

/**
 * Resolves the database schema of a service the way its source connector does.
 * Precedence: service YAML config > per-service DB credentials > `DB_SCHEMA` > `public`.
 */
export const resolveServiceSchema = (
  serviceConfig: ServiceConfig | undefined,
  credentials: CredentialsWithDatabases | undefined | null,
): string =>
  serviceConfig?.schema ||
  (serviceConfig?.db_name ? credentials?.databases?.[serviceConfig.db_name]?.db_schema : undefined) ||
  process.env.DB_SCHEMA ||
  DEFAULT_DATABASE_SCHEMA;
