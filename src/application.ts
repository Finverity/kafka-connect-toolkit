import { writeFileSync } from 'node:fs';
import { ArgumentParser, type ParsedArgs } from './cli/argument-parser.js';
import { ConfigurationManager } from './config/configuration-manager.js';
import { CredentialManager, type CredentialDefaults } from './credentials/credential-manager.js';
import { EnvironmentDetector, type EnvironmentInfo } from './environment/environment-detector.js';
import { logger } from './logger/logger.js';
import { messageOf, type OperationArgs, type OperationName, type OperationResult } from './operations/operation.js';
import { OperationManager } from './operations/operation-manager.js';
import { RenderOperation } from './operations/render-operation.js';
import { KafkaConnectService } from './services/kafka-connect-service.js';
import type { ApplicationCredentials, Credentials, ExtendedConfig, ToolkitConfig } from './types.js';

/** Operations that still run (with empty credentials) when credentials cannot be loaded. */
const CREDENTIAL_OPTIONAL_OPERATIONS: OperationName[] = ['status', 'removeAll'];

export interface ApplicationOptions {
  /** Fallback values (project name, local database, ...). See {@link CredentialDefaults}. */
  defaults?: Partial<CredentialDefaults>;
  /** Directory a relative `--config` path is resolved against. Defaults to the working directory. */
  baseDir?: string;
  /** Argument values applied when the command line does not set them, e.g. `{ prune: 'all' }`. */
  defaultArgs?: Partial<Pick<OperationArgs, 'prune' | 'configFile'>>;
  operationManager?: OperationManager;
}

/** Orchestrates one run: arguments → credentials → configuration → operation. */
export class Application {
  private readonly argumentParser = new ArgumentParser();
  private readonly configurationManager = new ConfigurationManager();
  private readonly environmentDetector = new EnvironmentDetector();
  private readonly credentialManager: CredentialManager;
  private readonly operationManager: OperationManager;

  constructor(private readonly options: ApplicationOptions = {}) {
    this.credentialManager = new CredentialManager(options.defaults);
    this.operationManager = options.operationManager ?? new OperationManager();
  }

  /**
   * Runs one operation. Never calls `process.exit`.
   * @param argv - Arguments without the node binary and script, e.g. `['sync', '-c', 'config.yaml']`.
   * @returns The exit code: 0 success, 1 error, other values as the operation reports (doctor: 2).
   */
  async run(argv: string[]): Promise<number> {
    try {
      const args = this.parseArgs(argv);
      return await this.execute(args);
    } catch (error) {
      this.handleError(error);
      return 1;
    }
  }

  parseArgs(argv: string[]): ParsedArgs {
    const args = this.argumentParser.parse(argv);
    if (
      this.options.defaultArgs?.prune &&
      args.prune === undefined &&
      (args.operation === 'sync' || args.operation === 'plan')
    ) {
      args.prune = this.options.defaultArgs.prune;
    }
    return args;
  }

  async execute(args: ParsedArgs): Promise<number> {
    if (args.debug) {
      logger.level = 'debug';
    } else if (args.operation === 'render' && !args.output) {
      // The JSON goes to stdout: keep the logs out of it.
      logger.level = 'error';
    }
    const environment = this.environmentDetector.detect();
    logger.info('🌍 Environment: %s (%s)', environment.name, environment.type);

    const { config, credentials } = await this.loadConfigurationAndCredentials(args);
    const connectorService = new KafkaConnectService({
      kafkaConnectUrl: config.kafka_connect?.kafka_connect_url,
      debug: config.debug || false,
    });

    const result = await this.runOperation(args, { connectorService, config, credentials, environment });
    this.logResults(result, environment);
    return result.exitCode ?? 0;
  }

  private async runOperation(
    args: ParsedArgs,
    context: {
      connectorService: KafkaConnectService;
      config: ExtendedConfig;
      credentials: Credentials;
      environment: EnvironmentInfo;
    },
  ): Promise<OperationResult> {
    if (args.operation === 'render' && args.output) {
      const output = args.output;
      const render = new RenderOperation((text) => writeFileSync(output, text));
      return render.execute({ ...context, args });
    }
    return this.operationManager.execute(args.operation, { ...context, args });
  }

  /**
   * Application credentials render the configuration templates; the rendered configuration then
   * names the databases whose credentials are loaded.
   */
  async loadConfigurationAndCredentials(
    args: OperationArgs,
  ): Promise<{ config: ExtendedConfig; credentials: Credentials }> {
    const application = await this.loadApplicationCredentials(args);
    const configFile = args.configFile || this.options.defaultArgs?.configFile || 'config.yaml';
    const rawConfig: ToolkitConfig = this.configurationManager.load(
      configFile,
      { ...application },
      this.options.baseDir,
    );
    this.configurationManager.validate(rawConfig);

    const databaseNames = [
      ...new Set(
        Object.values(rawConfig.connectors)
          .map((service) => service.db_name)
          .filter(Boolean),
      ),
    ];
    const databases = await this.credentialManager.loadDatabaseCredentials(databaseNames).catch((error: unknown) => {
      if (!CREDENTIAL_OPTIONAL_OPERATIONS.includes(args.operation)) throw error;
      logger.warn('Failed to load database credentials: %s', messageOf(error));
      return {};
    });
    const credentials: Credentials = { application, databases };
    logger.info('Successfully loaded application credentials');
    return { config: this.configurationManager.extend(rawConfig, credentials), credentials };
  }

  private async loadApplicationCredentials(args: OperationArgs): Promise<ApplicationCredentials> {
    try {
      return await this.credentialManager.loadApplicationCredentials();
    } catch (error) {
      if (!CREDENTIAL_OPTIONAL_OPERATIONS.includes(args.operation)) {
        throw error;
      }
      logger.warn('Failed to load credentials: %s', messageOf(error));
      return {};
    }
  }

  logResults(result: OperationResult, environment: EnvironmentInfo): void {
    const messages: Partial<Record<OperationName, string>> = {
      status: '✅ Status check completed successfully',
      removeAll: `🗑️ Remove operation completed. Removed: ${String(result.total_removed)}`,
      sync: '🔄 Sync operation completed',
      plan: '🔎 Plan completed (nothing was written)',
      init: '🎯 Initialization completed',
      prepare: '🧰 Prepare completed',
      doctor: result.healthy ? '🩺 Debezium doctor: CDC healthy' : '🩺 Debezium doctor: CDC UNHEALTHY (see report)',
    };
    if (result.operation === 'render') {
      return;
    }
    logger.info('%s (%s)', messages[result.operation] || '✅ Operation completed', environment.name);
    if (result.summary) {
      logger.info({ summary: result.summary }, 'Summary');
    }
    if (result.snapshotSummary) {
      logger.info({ snapshots: result.snapshotSummary }, '📸 Snapshot Summary');
    }
  }

  handleError(error: unknown): void {
    logger.error('❌ Application error: %s', messageOf(error));
    if (error instanceof Error && error.stack && logger.level === 'debug') {
      logger.debug('Stack trace: %s', error.stack);
    }
  }
}
