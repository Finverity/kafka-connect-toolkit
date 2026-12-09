import { logger } from '../logger/logger.js';
import { COLUMN_EXCLUDE_ENTRY_PATTERN, parseColumnExcludeList } from './column-exclude-list.js';
import type { ServiceConfig, ToolkitConfig } from '../types.js';

const REQUIRED_SOURCE_FIELDS = ['db_name', 'connector_name', 'tables'] as const;

/**
 * Validates a loaded configuration.
 * @throws Error naming the first problem found.
 */
export const validateConfig = (config: unknown): void => {
  logger.debug('Starting configuration validation');
  validateBasicConfig(config);
  validateConnectorsConfig((config as ToolkitConfig).connectors);
  logger.debug('Configuration validation completed successfully');
};

const validateBasicConfig = (config: unknown): void => {
  if (!config || typeof config !== 'object') {
    throw new Error('Configuration must be a valid object');
  }
  const candidate = config as Partial<ToolkitConfig>;
  if (!candidate.connectors || typeof candidate.connectors !== 'object') {
    throw new Error('connectors configuration is required');
  }
  if (candidate.kafka_connect && typeof candidate.kafka_connect !== 'object') {
    throw new Error('kafka_connect must be an object');
  }
};

const validateConnectorsConfig = (connectors: Record<string, ServiceConfig>): void => {
  logger.debug('Validating individual connector configurations');
  for (const [serviceName, connectorConfig] of Object.entries(connectors)) {
    if (!connectorConfig.connector_name) {
      logger.debug('Skipping validation for target-only database: %s', serviceName);
      continue;
    }
    validateRequiredFields(serviceName, connectorConfig);
    validateTablesConfiguration(serviceName, connectorConfig);
    validateColumnExcludeList(serviceName, connectorConfig);
    logger.debug('Connector configuration for %s is valid', serviceName);
  }
};

const validateRequiredFields = (serviceName: string, connectorConfig: ServiceConfig): void => {
  for (const field of REQUIRED_SOURCE_FIELDS) {
    if (!connectorConfig[field]) {
      throw new Error(`${field} is required for connector ${serviceName}`);
    }
  }
};

const validateTablesConfiguration = (serviceName: string, connectorConfig: ServiceConfig): void => {
  if (!Array.isArray(connectorConfig.tables) || connectorConfig.tables.length === 0) {
    throw new Error(`tables must be a non-empty array for connector ${serviceName}`);
  }
};

const validateColumnExcludeList = (serviceName: string, connectorConfig: ServiceConfig): void => {
  if (connectorConfig.column_exclude_list && typeof connectorConfig.column_exclude_list !== 'string') {
    throw new Error(`column_exclude_list must be a string for connector ${serviceName}`);
  }
  // A malformed entry would not fail in Debezium: it would match no column and silently exclude
  // nothing, so it is refused here instead.
  for (const entry of parseColumnExcludeList(connectorConfig.column_exclude_list)) {
    const match = COLUMN_EXCLUDE_ENTRY_PATTERN.exec(entry);
    if (!match) {
      throw new Error(`column_exclude_list entry "${entry}" of connector ${serviceName} must be table.column`);
    }
    if (!connectorConfig.tables?.includes(match[1])) {
      throw new Error(`column_exclude_list entry "${entry}" of connector ${serviceName} names a table not in tables`);
    }
  }
};
