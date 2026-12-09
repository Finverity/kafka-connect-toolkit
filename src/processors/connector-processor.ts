import { CONNECTOR_STATE } from '../config/constants.js';
import { logger } from '../logger/logger.js';
import { messageOf, type ConnectorActionResult } from '../operations/operation.js';
import type { KafkaConnectService } from '../services/kafka-connect-service.js';
import type {
  BuilderCredentials,
  BuiltSinkConnector,
  ConnectorDefinition,
  ConnectorStatus,
  DataShareConfig,
  KafkaConnectSection,
  ServiceConfig,
} from '../types.js';

export interface SourceConnectorEntry {
  type: 'source';
  serviceName: string;
  serviceConfig: ServiceConfig;
  connectorConfig: ConnectorDefinition;
  resultKey: string;
}

export interface SinkConnectorEntry {
  type: 'sink';
  serviceName: string;
  dataShareName: string;
  dataShare: DataShareConfig;
  connectorConfig: BuiltSinkConnector;
  resultKey: string;
}

export type ConnectorEntry = SourceConnectorEntry | SinkConnectorEntry;

/** Template method: build every connector of one kind, create the ones Connect does not have yet. */
export abstract class ConnectorProcessor<TEntry extends ConnectorEntry> {
  protected projectName = '';
  protected connectionConfig: Partial<KafkaConnectSection> = {};
  results: Record<string, ConnectorActionResult> = {};

  constructor(
    protected readonly connectorService: KafkaConnectService | null,
    protected readonly credentials: BuilderCredentials = {},
  ) {}

  async process(
    connectors: Record<string, ServiceConfig>,
    projectName: string,
    connectionConfig: Partial<KafkaConnectSection>,
  ): Promise<Record<string, ConnectorActionResult>> {
    this.initialize(projectName, connectionConfig);
    for (const entry of this.getConnectorConfigs(connectors)) {
      await this.processConnector(entry);
    }
    return this.results;
  }

  initialize(projectName: string, connectionConfig: Partial<KafkaConnectSection>): void {
    this.projectName = projectName;
    this.connectionConfig = connectionConfig;
  }

  abstract getConnectorConfigs(connectors: Record<string, ServiceConfig>): Generator<TEntry>;

  abstract processConnector(entry: TEntry): Promise<void>;

  protected get service(): KafkaConnectService {
    if (!this.connectorService) {
      throw new Error('This processor was created without a Kafka Connect service');
    }
    return this.connectorService;
  }

  async getConnectorStatus(connectorName: string): Promise<ConnectorStatus | null> {
    try {
      return await this.service.getConnectorStatus(connectorName);
    } catch (error) {
      logger.error('Failed to get status for %s: %s', connectorName, messageOf(error));
      return null;
    }
  }

  async createConnector(connectorConfig: ConnectorDefinition, resultKey: string): Promise<void> {
    try {
      await this.service.createConnector(connectorConfig);
      this.results[resultKey] = { action: 'created', connector_name: connectorConfig.name };
      await this.waitForConnectorState(connectorConfig.name, CONNECTOR_STATE.RUNNING);
    } catch (error) {
      logger.error('Failed to create connector %s: %s', connectorConfig.name, messageOf(error));
      this.results[resultKey] = { action: 'failed', error: messageOf(error) };
    }
  }

  async waitForConnectorState(connectorName: string, desiredState: string, timeout = 30_000): Promise<void> {
    try {
      await this.service.waitForConnectorState(connectorName, desiredState, timeout);
    } catch (error) {
      logger.warn('Timeout waiting for %s to reach %s: %s', connectorName, desiredState, messageOf(error));
    }
  }
}
