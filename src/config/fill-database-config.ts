import { logger } from '../logger/logger.js';
import type { DatabaseCredential, ServiceConfig, ToolkitConfig } from '../types.js';

interface ConnectionMapping {
  configKey: 'db_host' | 'db_port' | 'db_user' | 'db_password';
  credentialKey: keyof DatabaseCredential;
  baseConfigKey: 'db_host' | 'db_port' | 'db_user' | 'db_password';
}

const CONNECTION_MAP: ConnectionMapping[] = [
  { configKey: 'db_host', credentialKey: 'db_host', baseConfigKey: 'db_host' },
  { configKey: 'db_port', credentialKey: 'db_port', baseConfigKey: 'db_port' },
  { configKey: 'db_user', credentialKey: 'db_user', baseConfigKey: 'db_user' },
  { configKey: 'db_password', credentialKey: 'db_pass', baseConfigKey: 'db_password' },
];

/**
 * Fills each service's missing connection settings. Precedence: the service YAML,
 * then the credentials of its database, then the `kafka_connect` base connection.
 * @returns A deep copy; the input is not modified.
 */
export const fillMissingDbConfig = (
  config: ToolkitConfig,
  databaseCredentials: Record<string, DatabaseCredential>,
): ToolkitConfig => {
  logger.debug('Filling missing database configuration');
  // JSON round-trip (not structuredClone) on purpose: it drops undefined keys, as the connector JSON does.
  const extendedConfig = JSON.parse(JSON.stringify(config)) as ToolkitConfig;
  for (const [serviceName, connectorConfig] of Object.entries(extendedConfig.connectors)) {
    fillServiceDbConfig(serviceName, connectorConfig, databaseCredentials, extendedConfig);
  }
  return extendedConfig;
};

const fillServiceDbConfig = (
  serviceName: string,
  connectorConfig: ServiceConfig,
  databaseCredentials: Record<string, DatabaseCredential>,
  extendedConfig: ToolkitConfig,
): void => {
  const dbName = connectorConfig.db_name;
  const dbCredential = databaseCredentials[dbName];
  logger.debug('Processing service: %s with db: %s', serviceName, dbName);
  if (!dbCredential) {
    logger.warn('No database credentials found for service: %s (db: %s)', serviceName, dbName);
  }
  for (const mapping of CONNECTION_MAP) {
    const current = connectorConfig[mapping.configKey];
    if (!current || current === 'null') {
      const fallback = dbCredential?.[mapping.credentialKey] || extendedConfig.kafka_connect?.[mapping.baseConfigKey];
      (connectorConfig as Record<string, unknown>)[mapping.configKey] = fallback;
    }
  }
  logger.debug(
    'Filled database configuration for service: %s - Host: %s:%s',
    serviceName,
    connectorConfig.db_host,
    connectorConfig.db_port,
  );
};
