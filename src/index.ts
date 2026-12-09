/**
 * Public API of @finverity/kafka-connect-toolkit.
 *
 * CLI:      npx kafka-connect-toolkit sync -c config.yaml
 * Library:  import { runCli, Application, buildExpectedConnectors } from '@finverity/kafka-connect-toolkit';
 */
export { Application, type ApplicationOptions } from './application.js';
export { runCli, type RunCliOptions } from './cli/run-cli.js';
export { ArgumentParser, DEFAULT_CONFIG_FILE, type ParsedArgs } from './cli/argument-parser.js';

export { loadConfig, loadYamlFile, type TemplateVariables } from './config/config-loader.js';
export { validateConfig } from './config/config-validator.js';
export { fillMissingDbConfig } from './config/fill-database-config.js';
export { ConfigurationManager } from './config/configuration-manager.js';
export { resolveServiceSchema } from './config/resolve-service-schema.js';
export * from './config/constants.js';

export {
  CredentialManager,
  DEFAULT_CREDENTIAL_DEFAULTS,
  mapDbSecret,
  readDbConfigEntries,
  type CredentialDefaults,
} from './credentials/credential-manager.js';
export { SecretProviderFactory } from './secrets/secret-provider-factory.js';
export type { SecretProvider, SecretProviderCreator, SecretValue } from './secrets/secret-provider.js';

export { KafkaAuthStrategyFactory } from './auth/kafka-auth-strategy-factory.js';
export type { KafkaAuthStrategy } from './auth/kafka-auth-strategy.js';

export { SourceConfigBuilder } from './builders/source-config-builder.js';
export { SinkConfigBuilder, resolveJdbcSinkConnectorClass } from './builders/sink-config-builder.js';
export { buildExpectedConnectors, type ExpectedConnector } from './processors/expected-connectors.js';

export { KafkaConnectService, type KafkaConnectServiceOptions } from './services/kafka-connect-service.js';
export { DatabaseSnapshotSignaler } from './services/database-snapshot-signaler.js';

export { EnvironmentDetector, type EnvironmentInfo } from './environment/environment-detector.js';
export { OperationManager } from './operations/operation-manager.js';
export {
  Operation,
  OPERATION_NAMES,
  type OperationArgs,
  type OperationContext,
  type OperationName,
  type OperationResult,
} from './operations/operation.js';
export { SyncOperation, PRUNE_MODES, DEFAULT_PRUNE_MODE, type PruneMode } from './operations/sync-operation.js';
export { InitOperation } from './operations/init-operation.js';
export { StatusOperation } from './operations/status-operation.js';
export { StopAllOperation } from './operations/stop-all-operation.js';
export { ResumeAllOperation } from './operations/resume-all-operation.js';
export { RemoveAllOperation } from './operations/remove-all-operation.js';
export { PrepareOperation, buildPrepareStatements } from './operations/prepare-operation.js';
export { RenderOperation } from './operations/render-operation.js';
export { DoctorOperation } from './operations/doctor-operation.js';

export { logger } from './logger/logger.js';
export type * from './types.js';
